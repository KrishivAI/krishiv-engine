#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# delta-spark reads the tables a Krishiv stream sink put back to an earlier epoch: step 1 the ignored Rust test writes
# them (restore, writer token and epoch in one commit) and records the rows it reads; step 2 Spark 4.2.0 + delta-spark
# 4.4.1 reads every version, the `txn` state from the log and from its own checkpoint, and writes on top. Needs Docker
# and network (delta-spark is fetched by Spark's --packages). Run from the repository root; OUT, an empty directory,
# defaults to a fresh temporary one.
set -euo pipefail
if [ -z "${OUT:-}" ]; then
    OUT="$(mktemp -d)"
    # A failed run leaves nothing behind; a directory the caller named is the caller's.
    trap 'status=$?; [ "$status" -eq 0 ] || rm -rf -- "$OUT"' EXIT
fi
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.2.0}"
if [ -n "$(ls -A "$OUT")" ]; then
    echo "$OUT is not empty" >&2
    exit 1
fi
export KRISHIV_DELTA_RESTORE_OUT="$OUT"
cargo nextest run -p krishiv-connectors-delta --run-ignored only -E 'test(krishiv_restores_a_stream_sinks_table)'
# <out> is mounted at the same path, so both engines name the tables alike.
docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
    -v /etc/group:/etc/group:ro -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
    "$IMAGE" --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
    /scripts/delta_mv_restore_readback.py "$OUT"
echo "delta restore read-back passed; artifacts in $OUT"

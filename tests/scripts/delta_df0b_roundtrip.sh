#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Round trip of Krishiv's own Delta log actions (DF-0b, design note 0.4-delta-actions §4 item 3, delta-spark
# side): Krishiv's writer commits each case on a copy of a delta-spark 4.4.1 oracle table (property change,
# protocol upgrade, change data feed enabled, column mapping add/rename/drop, column mapping turned on, type
# widening of a data column and of a partition column, a replace keeping partitioning) and records what the
# kernel reads back; Spark 4.2.0 + delta-spark 4.4.1 reads each table, compares schema, partitioning,
# properties, protocol and history with Krishiv's record and the rows with the oracle table's, then appends a
# row and reads it back. Needs Docker and network (delta-spark is fetched by
# Spark's --packages). Run from the repository root; OUT defaults to a fresh temporary directory.
#
# Not covered here yet (writers land in later PRs): row tracking enabled in three commits (DF-12), In-Commit
# Timestamps on create then append (create path), CDF writes with cdc files (DF-5).
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.2.0}"
export KRISHIV_DF0B_OUT="$OUT"
rm -rf "$OUT/delta" "$OUT/KRISHIV-DF0B.json" "$OUT/SPARK-DF0B.json"
cargo nextest run -p krishiv-connectors-delta --run-ignored only -E 'test(krishiv_writes_df0b_tables)'
# <out> is mounted at the same path, so both engines name the tables alike.
docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
    -v /etc/group:/etc/group:ro -v "$PWD/tests/scripts:/scripts:ro" \
    -v "$PWD/tests/fixtures/delta-4.4.1:/fixtures:ro" --entrypoint /opt/spark/bin/spark-submit \
    "$IMAGE" --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
    /scripts/check_delta_df0b.py "$OUT" /fixtures
echo "delta DF-0b round trip passed; artifacts in $OUT"

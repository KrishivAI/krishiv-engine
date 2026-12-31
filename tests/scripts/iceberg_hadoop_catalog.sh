#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Spark 4.1.0 + Iceberg 1.12.0 and Krishiv write one Hadoop-catalog warehouse in turn: Spark makes tables, Krishiv
# INSERT statements through a declared `hadoop` catalog with `option.write = true`, Spark reads that and appends,
# Krishiv reads Spark's commit and runs INSERT statements on top. Two more tables are written by both engines through
# their path only (`df.write.format("iceberg").save(path)`), appends and dynamic overwrites. Needs Docker and network
# (the Iceberg runtime jar is fetched by Spark's --packages). Run from the repository root; OUT defaults to a fresh
# temporary directory.
set -euo pipefail
OUT="${OUT:-$(mktemp -d)}"
OUT="$(cd "$OUT" && pwd -P)"
IMAGE="${SPARK_IMAGE:-apache/spark:4.1.0}"
export KRISHIV_ICEBERG_HADOOP_OUT="$OUT"
rm -rf "$OUT/wh" "$OUT/SPARK-create.json" "$OUT/SPARK-readback.json"
spark() {
    # <out> is mounted at the same path: Iceberg metadata holds absolute paths.
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit "$IMAGE" \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
        --repositories https://maven-central.storage-download.googleapis.com/maven2 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_hadoop_catalog.py "$1" "$OUT"
}
krishiv() {
    cargo nextest run -p krishiv-catalogs --features session --run-ignored only -E "test($1)"
}
spark create
krishiv krishiv_inserts_into_spark_tables
krishiv krishiv_saves_by_path_into_spark_tables
spark readback
krishiv krishiv_inserts_on_top_of_spark
krishiv krishiv_saves_by_path_on_top_of_spark
echo "hadoop catalog conformance passed; artifacts in $OUT"

#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# One SQLite catalog file used by Spark (Iceberg's `type=jdbc` catalog) and by Krishiv (`type=sql`) in turn
# (nightly job `metastore-interop`; needs Docker and a network for the first run's packages).
#
#   tests/scripts/sql_catalog_interop.sh all DIR      # Spark makes a table, Krishiv's test, Spark checks
#   tests/scripts/sql_catalog_interop.sh create DIR   # DIR: an empty directory for the catalog file and warehouse
#   tests/scripts/sql_catalog_interop.sh check DIR    # after a_catalog_file_of_spark_takes_ddl_and_appends
set -euo pipefail

step=${1:?all, create or check}
dir=$(realpath "${2:?the directory of the catalog file}")
image=${KRISHIV_INTEROP_SPARK_IMAGE:-apache/spark@sha256:370ada682945240b41cc2785aeb0b12c1b276b5bb46fc3930ba6732726ed6836} # 4.1.0
here=$(cd "$(dirname "$0")" && pwd)

spark() { # step
    mkdir -p "$dir/.work"
    # The files must belong to the caller, and Hadoop wants a name for the user.
    echo "krishiv:x:$(id -u):$(id -g)::$dir/.work:/bin/bash" >"$dir/.work/passwd"
    timeout 600 docker run --rm --user "$(id -u):$(id -g)" -e HOME="$dir/.work" -w "$dir/.work" \
        -v "$dir:$dir" -v "$dir/.work/passwd:/etc/passwd:ro" -v "$here:/scripts:ro" "$image" \
        /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.xerial:sqlite-jdbc:3.50.3.0 \
        --conf spark.jars.ivy="$dir/.work/ivy" --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=1 \
        --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
        --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.lake.type=jdbc \
        --conf "spark.sql.catalog.lake.uri=jdbc:sqlite:$dir/catalog.db" \
        --conf "spark.sql.catalog.lake.warehouse=file://$dir/wh" \
        --conf spark.sql.catalog.lake.jdbc.schema-version=V1 \
        /scripts/sql_catalog_interop.py "$1" 2>"$dir/.work/spark.log" ||
        { tail -40 "$dir/.work/spark.log" >&2; return 1; }
}

case $step in
all)
    "$0" create "$dir"
    KRISHIV_SQL_INTEROP_DIR=$dir cargo nextest run -p krishiv-catalogs --features session,sqlite,testing --locked \
        --no-tests=fail -E 'test(a_catalog_file_of_spark_takes_ddl_and_appends)'
    "$0" check "$dir"
    ;;
create | check) spark "$step" ;;
*)
    echo "unknown step $step" >&2
    exit 2
    ;;
esac

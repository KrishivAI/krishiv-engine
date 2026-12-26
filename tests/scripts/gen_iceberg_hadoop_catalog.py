# SPDX-License-Identifier: Apache-2.0
"""Spark 4.1.0 + Iceberg 1.12.0 and Krishiv write the same tables of one Hadoop-catalog warehouse, in turn.

``create``: Spark makes ``plain`` and ``part`` (partitioned by ``name``) in ``<out>/wh`` with one append each.
``readback``: after Krishiv's ``INSERT``s through its declared ``hadoop`` catalog, Spark records what it reads (rows
and snapshots), appends one row through its own catalog and records the rows again. Each mode writes
``<out>/SPARK-<mode>.json``; the Rust tests ``hadoop_spark_tests`` of krishiv-catalogs compare them with what Krishiv
wrote and read. Nothing here is a hand-written expectation.

Run through ``tests/scripts/iceberg_hadoop_catalog.sh`` (it mounts ``<out>`` and calls spark-submit).
"""

import json
import os
import sys

from pyspark.sql import SparkSession

TABLES = {"plain": "", "part": "PARTITIONED BY (name)"}


def rows(spark, table):
    return [[r["id"], r["name"]] for r in spark.sql(f"SELECT id, name FROM {table} ORDER BY id, name").collect()]


def snapshots(spark, table):
    query = (
        "SELECT snapshot_id, parent_id, operation, summary['total-records'] AS total_records "
        f"FROM {table}.snapshots ORDER BY committed_at, snapshot_id"
    )
    return [r.asDict() for r in spark.sql(query).collect()]


def create(spark, table, name):
    spark.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) USING iceberg {TABLES[name]}")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    return {"rows": rows(spark, table)}


def readback(spark, table, _name):
    out = {"before": rows(spark, table), "snapshots": snapshots(spark, table)}
    spark.sql(f"INSERT INTO {table} VALUES (200, 'spark')")
    out["after"] = rows(spark, table)
    return out


def main(mode, out_dir):
    step = {"create": create, "readback": readback}[mode]
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", os.path.join(out_dir, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    result = {name: step(spark, f"o.db.{name}", name) for name in TABLES}
    with open(os.path.join(out_dir, f"SPARK-{mode}.json"), "w") as f:
        json.dump(result, f, indent=1, sort_keys=True)
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("create", "readback"):
        sys.exit("usage: gen_iceberg_hadoop_catalog.py create|readback <out dir>")
    main(sys.argv[1], sys.argv[2])

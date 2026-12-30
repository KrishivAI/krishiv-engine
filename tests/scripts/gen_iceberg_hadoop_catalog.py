# SPDX-License-Identifier: Apache-2.0
"""Spark 4.1.0 + Iceberg 1.12.0 and Krishiv write the same tables of one Hadoop-catalog warehouse, in turn.

``create``: Spark makes ``plain`` and ``part`` (partitioned by ``name``) in ``<out>/wh`` with one append each.
``readback``: after Krishiv's ``INSERT``s through its declared ``hadoop`` catalog, Spark records what it reads (rows
and snapshots), appends one row through its own catalog and records the rows again. ``by_path`` and ``by_path_part``
are the same two tables for writes by path: Krishiv and Spark read and append with ``load(path)`` and ``save(path)``.
Each mode writes ``<out>/SPARK-<mode>.json``; the Rust tests ``hadoop_spark_tests`` of krishiv-catalogs compare them
with what Krishiv wrote and read. Nothing here is a hand-written expectation.

Run through ``tests/scripts/iceberg_hadoop_catalog.sh`` (it mounts ``<out>`` and calls spark-submit).
"""

import json
import os
import sys

from pyspark.sql import SparkSession

TABLES = {
    "plain": "",
    "part": "PARTITIONED BY (name)",
    "by_path": "",
    "by_path_part": "PARTITIONED BY (name)",
}
BY_PATH = ("by_path", "by_path_part")


def rows(spark, table, path=None):
    df = spark.table(table) if path is None else spark.read.format("iceberg").load(path)
    return [[r["id"], r["name"]] for r in df.select("id", "name").orderBy("id", "name").collect()]


def snapshots(spark, table):
    query = (
        "SELECT snapshot_id, parent_id, operation, summary['total-records'] AS total_records "
        f"FROM {table}.snapshots ORDER BY committed_at, snapshot_id"
    )
    return [r.asDict() for r in spark.sql(query).collect()]


def create(spark, table, name, _path):
    spark.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) USING iceberg {TABLES[name]}")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    return {"rows": rows(spark, table)}


def readback(spark, table, name, path):
    path = path if name in BY_PATH else None
    out = {"before": rows(spark, table, path), "snapshots": snapshots(spark, table)}
    if path is None:
        spark.sql(f"INSERT INTO {table} VALUES (200, 'spark')")
    else:
        spark.sql("SELECT 200L AS id, 'spark' AS name").write.format("iceberg").mode("append").save(path)
    out["after"] = rows(spark, table, path)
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
    db = os.path.join(out_dir, "wh", "db")
    result = {name: step(spark, f"o.db.{name}", name, os.path.join(db, name)) for name in TABLES}
    with open(os.path.join(out_dir, f"SPARK-{mode}.json"), "w") as f:
        json.dump(result, f, indent=1, sort_keys=True)
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("create", "readback"):
        sys.exit("usage: gen_iceberg_hadoop_catalog.py create|readback <out dir>")
    main(sys.argv[1], sys.argv[2])

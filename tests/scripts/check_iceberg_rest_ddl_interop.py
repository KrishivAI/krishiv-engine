# SPDX-License-Identifier: Apache-2.0
"""Spark's half of the DDL interop run: reads what Krishiv's DDL left in an Iceberg REST catalog.

Run by iceberg_rest_ddl_interop.sh, after the Rust test that writes. The catalog is at ICEBERG_REST_URL.
"""

import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("ice-sql-1-interop")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.r", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.r.type", "rest")
    .config("spark.sql.catalog.r.uri", os.environ["ICEBERG_REST_URL"])
    .getOrCreate()
)


def rows(sql):
    return [tuple(r) for r in spark.sql(sql).collect()]


def expect(what, got, want):
    if got != want:
        raise SystemExit(f"{what}: got {got!r}, want {want!r}")


schemas = sorted(r[0] for r in rows("SHOW NAMESPACES IN r"))
expect("schemas", schemas, ["interop"])
schema = dict(rows("DESCRIBE NAMESPACE EXTENDED r.interop"))
expect("schema comment", schema.get("Comment"), "made by krishiv")
expect("schema property", "(k,v)" in schema.get("Properties", ""), True)
expect("tables", sorted(r[1] for r in rows("SHOW TABLES IN r.interop")), ["emptied", "merged", "t"])

expect("rows", rows("SELECT id, name FROM r.interop.t ORDER BY id"), [(1, "a"), (2, "b")])
expect("property", dict(rows("SHOW TBLPROPERTIES r.interop.t")).get("a"), "1")
described = {r[0]: r[1] for r in rows("DESCRIBE TABLE EXTENDED r.interop.t")}
expect("table comment", described.get("Comment"), "a table")
expect("partitions", sorted(r[0].name for r in rows("SELECT partition FROM r.interop.t.partitions")), ["a", "b"])
expect("truncated", rows("SELECT id FROM r.interop.emptied"), [])

expect(
    "merged rows",
    rows("SELECT id, name FROM r.interop.merged ORDER BY id"),
    [(1, "m"), (3, "c"), (4, "n")],
)

# Spark can write the table Krishiv made.
spark.sql("INSERT INTO r.interop.t VALUES (3, 'c')")
expect("after Spark's insert", rows("SELECT id FROM r.interop.t ORDER BY id"), [(1,), (2,), (3,)])
print("interop: ok")

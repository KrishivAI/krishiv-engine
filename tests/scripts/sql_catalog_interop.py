# SPDX-License-Identifier: Apache-2.0
"""Spark's half of the SQL catalog interop (`sql_catalog_interop.sh`), on Iceberg's `type=jdbc` catalog over SQLite.

`create` makes `lake.spark.k`. `check` reads what Krishiv appended to it, and reads and appends to the tables
Krishiv made, renamed and dropped in `lake.krishiv`.
"""

import sys

from pyspark.sql import SparkSession

step = sys.argv[1]
spark = SparkSession.builder.appName("sql-catalog-interop").getOrCreate()


def rows(table):
    return [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM lake.{table} ORDER BY id").collect()]


if step == "create":
    spark.sql("CREATE NAMESPACE lake.spark")
    spark.sql("CREATE TABLE lake.spark.k (id BIGINT, name STRING) USING iceberg")
    spark.sql("INSERT INTO lake.spark.k VALUES (1, 'a'), (2, 'b')")
elif step == "check":
    tables = sorted(r.tableName for r in spark.sql("SHOW TABLES IN lake.krishiv").collect())
    assert tables == ["Made", "new_name"], tables
    described = {r[0]: r[1] for r in spark.sql("DESCRIBE NAMESPACE lake.krishiv").collect()}
    assert described["Comment"] == "made by Krishiv", described
    assert described["Owner"], described
    for table, want in (
        ("spark.k", [(1, "a"), (2, "b"), (7, "krishiv")]),
        ("krishiv.Made", [(1, "krishiv")]),
        ("krishiv.new_name", [(3, "moved")]),
    ):
        got = rows(table)
        print("ROWS", table, got)
        assert got == want, got
        spark.sql(f"INSERT INTO lake.{table} VALUES (9, 'spark')")
        after = rows(table)
        assert after == [*want, (9, "spark")], after
else:
    raise SystemExit(f"unknown step {step!r}")
spark.stop()

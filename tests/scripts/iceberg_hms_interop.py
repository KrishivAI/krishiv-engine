# SPDX-License-Identifier: Apache-2.0
"""IF-2 PR 3 interop against a Hive metastore.

Spark makes `interop.k` (`create`), then reads what Krishiv appended and appends again (`read`).
`read-ddl` is the same for the schema `interop_ddl`, whose tables Krishiv made, renamed and dropped.

Run: spark-submit --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar iceberg_hms_interop.py \
    thrift://HOST:PORT file:///WAREHOUSE create|read|read-ddl
"""

import sys

from pyspark.sql import SparkSession

uri, wh, step = sys.argv[1], sys.argv[2], sys.argv[3]
spark = (
    SparkSession.builder.appName("if2-interop")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.h.type", "hive")
    .config("spark.sql.catalog.h.uri", uri)
    .config("spark.sql.catalog.h.warehouse", wh)
    .getOrCreate()
)
if step == "create":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS h.interop")
    spark.sql("DROP TABLE IF EXISTS h.interop.k")
    spark.sql("CREATE TABLE h.interop.k (id BIGINT, name STRING) USING iceberg")
    spark.sql("INSERT INTO h.interop.k VALUES (1, 'a'), (2, 'b')")
elif step == "read-ddl":
    tables = sorted(r.tableName for r in spark.sql("SHOW TABLES IN h.interop_ddl").collect())
    print("TABLES", tables)
    assert tables == ["made", "new_name"], tables
    # Two Krishiv sessions wrote `made` at once; `new_name` was renamed after its row was written.
    for table, want in (("made", [(1, "krishiv"), (2, "krishiv")]), ("new_name", [(3, "moved")])):
        query = f"SELECT id, name FROM h.interop_ddl.{table} ORDER BY id"
        got = [(r.id, r.name) for r in spark.sql(query).collect()]
        print("ROWS", table, got)
        assert got == want, got
        spark.sql(f"INSERT INTO h.interop_ddl.{table} VALUES (9, 'spark')")
        after = [(r.id, r.name) for r in spark.sql(query).collect()]
        assert after == [*want, (9, "spark")], after
elif step == "read":
    rows = spark.sql("SELECT id, name FROM h.interop.k ORDER BY id").collect()
    got = [(r.id, r.name) for r in rows]
    print("ROWS", got)
    # Krishiv appended (7, 'krishiv') between the two steps; without it the interop did not happen.
    assert got == [(1, "a"), (2, "b"), (7, "krishiv")], got
    spark.sql("INSERT INTO h.interop.k VALUES (9, 'spark-after')")
    print("SNAPSHOTS", spark.sql("SELECT count(*) FROM h.interop.k.snapshots").collect()[0][0])
    after = [(r.id, r.name) for r in spark.sql("SELECT id, name FROM h.interop.k ORDER BY id").collect()]
    print("ROWS2", after)
    assert after == [(1, "a"), (2, "b"), (7, "krishiv"), (9, "spark-after")], after
else:
    raise SystemExit(f"unknown step {step!r}")
spark.stop()

# SPDX-License-Identifier: Apache-2.0
"""Spark's ``writeTo(..).overwritePartitions()`` by table kind, with Spark 4.2.0 + delta-spark 4.4.1.

Run it inside the Spark image as ``gen_delta_fixtures.py`` describes, then copy
``$OUT/OVERWRITE-PARTITIONS.json`` to ``tests/fixtures/delta-4.4.1/``.
"""

import json
import sys

from pyspark.sql import SparkSession


def run(delta):
    b = SparkSession.builder.appName("f27").config("spark.sql.warehouse.dir", "/tmp/wh")
    if delta:
        b = b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    return b.getOrCreate()


spark = run(True)
spark.sparkContext.setLogLevel("ERROR")
out: dict[str, object] = {}


def rows(t):
    return sorted([list(r) for r in spark.table(t).collect()], key=repr)


def df(data, schema="id int, p string"):
    return spark.createDataFrame(data, schema)


def case(name, table, ddl, frame, seed=((1, "a"), (2, "b"), (3, None)), check=True, options=None):
    r = {"ddl": ddl}
    try:
        if ddl:
            spark.sql(f"DROP TABLE IF EXISTS {table}")
            spark.sql(ddl)
            if seed:
                df(list(seed)).write.insertInto(table)
        frame().writeTo(table).options(**(options or {})).overwritePartitions()
        r["ok"] = True
    except Exception as e:
        cond = getattr(e, "getCondition", lambda: None)()
        state = getattr(e, "getSqlState", lambda: None)()
        r["error"] = {
            "class": type(e).__name__,
            "condition": cond,
            "sqlState": state,
            "message": str(e).split("\n")[0][:600],
        }
    if check and ddl:
        r["rows"] = rows(table)
        try:
            h = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]
            r["history"] = {"operation": h["operation"], "parameters": h["operationParameters"]}
        except Exception:
            pass
    out[name] = r


def one():
    return df([(10, "a")])


for fmt in ("parquet", "delta"):
    part = f"CREATE TABLE t (id int, p string) USING {fmt} PARTITIONED BY (p)"
    flat = f"CREATE TABLE t (id int, p string) USING {fmt}"
    case(f"{fmt}.partitioned", "t", part, one)
    case(f"{fmt}.partitioned_null_partition", "t", part, lambda: df([(30, None)]))
    case(f"{fmt}.partitioned_new_partition", "t", part, lambda: df([(40, "z")]))
    case(f"{fmt}.partitioned_empty", "t", part, lambda: df([]))
    case(f"{fmt}.unpartitioned", "t", flat, one)
    case(f"{fmt}.unpartitioned_empty", "t", flat, lambda: df([]))
    case(f"{fmt}.reordered_columns", "t", part, lambda: df([("a", 10)], "p string, id int"))
    case(f"{fmt}.extra_column", "t", part, lambda: df([(10, "a", 1)], "id int, p string, x int"))
    case(f"{fmt}.missing_column", "t", part, lambda: df([("a",)], "p string"))
    case(f"{fmt}.no_partition_column", "t", part, lambda: df([(10,)], "id int"))
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    case(f"{fmt}.conf_static", "t", part, one)
    spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
wide = "CREATE TABLE t (id int, x int, p string) USING delta PARTITIONED BY (p)"
case("delta.missing_data_column", "t", wide, one, seed=None)
case(
    "delta.option_static",
    "t",
    "CREATE TABLE t (id int, p string) USING delta PARTITIONED BY (p)",
    one,
    options={"partitionOverwriteMode": "static"},
)
spark.sql("DROP TABLE IF EXISTS t")
case("missing_table", "nope", None, one, check=False)
spark.sql("CREATE OR REPLACE TEMP VIEW tv AS SELECT 1 AS id, 'a' AS p")
case("temp_view", "tv", None, one, check=False)
df([(1, "a"), (2, "b")]).write.format("delta").partitionBy("p").save("/tmp/bypath")
try:
    df([(10, "a")]).writeTo("delta.`/tmp/bypath`").overwritePartitions()
    out["delta.by_path"] = {
        "ok": True,
        "rows": sorted([list(r) for r in spark.read.format("delta").load("/tmp/bypath").collect()], key=repr),
    }
except Exception as e:
    out["delta.by_path"] = {"error": str(e).split("\n")[0][:600]}
with open(f"{sys.argv[1]}/OVERWRITE-PARTITIONS.json", "w") as f:
    json.dump(out, f, indent=1, sort_keys=True)
print("DONE", len(out))

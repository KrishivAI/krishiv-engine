# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL and long docstring lines)
"""Iceberg W1 golden (c) from a real Spark + Iceberg run (0.4 W1/W3): the DataFrame write paths.

Writes ``<out>/w1c-dfwriter.json``: a list of cases, each ``{name, steps: [{op, ok, error?, snapshot?, new_snapshots?, rows?}]}``.
Covers ``writeTo`` (create, createOrReplace, replace, append, overwritePartitions, overwrite(cond)), ``saveAsTable`` with every
SaveMode, ``insertInto`` (append, overwrite, by position) and ``DataFrameWriter.format("iceberg").save``. After each write the case
records the newest snapshot ``operation``, the stable summary counters and the number of snapshots the write added. Nothing is
hand-written.

    GEN=gen_iceberg_w1c_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KEYS = ("added-records", "deleted-records", "added-data-files", "deleted-data-files", "total-records")


def snaps(spark, table: str):
    return (
        spark.newSession()
        .sql(f"SELECT operation, summary FROM {table}.snapshots ORDER BY committed_at, snapshot_id")
        .collect()
    )


def step(spark, op: str, table: str, fn) -> dict:
    try:
        before = len(snaps(spark, table))
    except Exception:
        before = 0
    out: dict = {"op": op}
    try:
        fn()
        out["ok"] = True
    except PySparkException as e:
        return {
            **out,
            "ok": False,
            "error": {"class": e.getErrorClass(), "sqlstate": e.getSqlState(), "message": str(e).split("\n")[0]},
        }
    except Exception as e:  # Iceberg's own JVM errors carry no Spark class
        return {**out, "ok": False, "error": {"class": None, "sqlstate": None, "message": str(e).split("\n")[0][:300]}}
    s = snaps(spark, table)
    out["new_snapshots"] = len(s) - before
    if s:
        out["snapshot"] = {
            "operation": s[-1]["operation"],
            **{k: dict(s[-1]["summary"])[k] for k in KEYS if k in s[-1]["summary"]},
        }
    fresh = spark.newSession()
    out["rows"] = sorted(
        json.dumps(r.asDict(recursive=True), sort_keys=True, default=str) for r in fresh.table(table).collect()
    )
    return out


def df(spark, rows):
    return spark.createDataFrame(rows, "id INT, p STRING, v STRING")


A = [(1, "a", "x"), (2, "a", "y"), (3, "b", "z")]
B = [(2, "a", "Y"), (4, "c", "w")]


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-w1c-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    cases = []

    t = "o.db.wt"
    cases.append(
        {
            "name": "writeTo_modes",
            "steps": [
                step(spark, "append on a missing table", t, lambda: df(spark, A).writeTo(t).append()),
                step(
                    spark, "replace on a missing table", t, lambda: df(spark, A).writeTo(t).using("iceberg").replace()
                ),
                step(
                    spark,
                    "create",
                    t,
                    lambda: df(spark, A).writeTo(t).using("iceberg").partitionedBy(F.col("p")).create(),
                ),
                step(spark, "create again", t, lambda: df(spark, A).writeTo(t).using("iceberg").create()),
                step(spark, "append", t, lambda: df(spark, B).writeTo(t).append()),
                step(
                    spark, "overwritePartitions", t, lambda: df(spark, [(9, "a", "n")]).writeTo(t).overwritePartitions()
                ),
                step(
                    spark,
                    "overwrite(p = 'b')",
                    t,
                    lambda: df(spark, [(7, "b", "m")]).writeTo(t).overwrite(F.col("p") == "b"),
                ),
                step(
                    spark,
                    "overwrite(p = 'b') with a row outside the condition",
                    t,
                    lambda: df(spark, [(8, "z", "m")]).writeTo(t).overwrite(F.col("p") == "b"),
                ),
                step(spark, "overwrite(true)", t, lambda: df(spark, B).writeTo(t).overwrite(F.lit(True))),
                step(spark, "append an empty frame", t, lambda: df(spark, []).writeTo(t).append()),
                step(
                    spark,
                    "createOrReplace (new schema, keeps history)",
                    t,
                    lambda: df(spark, A).select("id", "p").writeTo(t).using("iceberg").createOrReplace(),
                ),
                step(spark, "append with an extra column", t, lambda: df(spark, A).writeTo(t).append()),
                step(
                    spark,
                    "append with columns in another order",
                    t,
                    lambda: df(spark, A).select("p", "id").writeTo(t).append(),
                ),
            ],
        }
    )

    cases.append(
        {
            "name": "writeTo_option_and_tableProperty",
            "steps": [
                step(
                    spark,
                    "create with tableProperty",
                    "o.db.wtp",
                    lambda: (
                        df(spark, A)
                        .writeTo("o.db.wtp")
                        .using("iceberg")
                        .tableProperty("write.format.default", "orc")
                        .tableProperty("format-version", "2")
                        .create()
                    ),
                ),
                step(
                    spark,
                    "append with an unknown option",
                    "o.db.wtp",
                    lambda: df(spark, B).writeTo("o.db.wtp").option("nope", "1").append(),
                ),
            ],
        }
    )

    t = "o.db.sat"
    steps = [
        step(
            spark,
            f"saveAsTable {m}",
            t,
            (lambda m=m: df(spark, A if m != "append" else B).write.format("iceberg").mode(m).saveAsTable(t)),
        )
        for m in ("errorifexists", "errorifexists", "append", "ignore", "overwrite")
    ]
    steps.append(
        step(
            spark,
            "saveAsTable overwrite, dynamic partition overwrite",
            t,
            lambda: (
                df(spark, [(5, "a", "d")])
                .write.format("iceberg")
                .mode("overwrite")
                .option("overwrite-mode", "dynamic")
                .saveAsTable(t)
            ),
        )
    )
    steps.append(
        step(
            spark,
            "saveAsTable append with a wider frame",
            t,
            lambda: df(spark, A).withColumn("w", F.lit(1)).write.format("iceberg").mode("append").saveAsTable(t),
        )
    )
    cases.append({"name": "saveAsTable_modes", "steps": steps})

    t = "o.db.ins"
    spark.sql(f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p)")
    cases.append(
        {
            "name": "insertInto",
            "steps": [
                step(spark, "insertInto", t, lambda: df(spark, A).write.insertInto(t)),
                step(
                    spark,
                    "insertInto overwrite (static: replaces everything)",
                    t,
                    lambda: df(spark, B).write.insertInto(t, overwrite=True),
                ),
                step(
                    spark,
                    "insertInto by position (names ignored)",
                    t,
                    lambda: df(spark, A).select("p", "id", "v").write.insertInto(t),
                ),
                step(
                    spark,
                    "insertInto with a missing column",
                    t,
                    lambda: df(spark, A).select("id", "p").write.insertInto(t),
                ),
                step(
                    spark,
                    "insertInto overwrite under dynamic partition overwrite",
                    t,
                    lambda: (
                        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic"),
                        df(spark, [(10, "a", "q")]).write.insertInto(t, overwrite=True),
                    ),
                ),
            ],
        }
    )
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")

    p = os.path.join(out, "wh", "db", "pathtbl")
    cases.append(
        {
            "name": "save_to_path",
            "steps": [
                step(
                    spark,
                    "save append to a path",
                    "o.db.ins",
                    lambda: df(spark, A).write.format("iceberg").mode("append").save(p),
                ),
            ],
        }
    )

    with open(os.path.join(out, "w1c-dfwriter.json"), "w") as f:
        f.write(json.dumps(cases, indent=2, sort_keys=True).replace(os.path.join(out, "wh"), "<warehouse>") + "\n")
    spark.stop()


if __name__ == "__main__":
    main()

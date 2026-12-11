# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL and long docstring lines)
"""Iceberg W1 golden (a) from a real Spark + Iceberg run (0.4 W1/W3): INSERT and INSERT OVERWRITE, ``USE cat.ns``, names.

Writes ``<out>/w1a-insert.json``: a list of cases, each ``{name, statements: [{sql, ok, rows | error}]}``. Per statement
the record holds the result rows (sorted JSON) for a query, or the error class, SQLSTATE and message for a failure.
Nothing is hand-written. Cases: static and dynamic INSERT OVERWRITE on a partitioned table (``partitionOverwriteMode``
static and dynamic), INSERT with a column list, INSERT OVERWRITE on an unpartitioned table, ``USE o.db`` then one- and
two-part names, ``USE`` / ``SET CATALOG`` of a missing catalog and namespace (``USE a.b`` is a namespace of the current catalog), the static ``spark.sql.defaultCatalog`` set at runtime, and INSERT into a missing table.

    GEN=gen_iceberg_w1a_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession


def record(spark, sql: str) -> dict:
    try:
        df = spark.sql(sql)
        if df.columns and not sql.lstrip().upper().startswith(("INSERT", "USE", "CREATE", "DROP")):
            rows = sorted(json.dumps(r.asDict(recursive=True), sort_keys=True, default=str) for r in df.collect())
            return {"sql": sql, "ok": True, "rows": rows}
        return {"sql": sql, "ok": True}
    except PySparkException as e:
        return {
            "sql": sql,
            "ok": False,
            "error": {"class": e.getErrorClass(), "sqlstate": e.getSqlState(), "message": str(e).split("\n")[0]},
        }
    except Exception as e:  # JVM errors without a Spark class (Iceberg's own)
        return {
            "sql": sql,
            "ok": False,
            "error": {"class": None, "sqlstate": None, "message": str(e).split("\n")[0][:300]},
        }


def case(spark, name: str, statements: list[str], conf: dict | None = None) -> dict:
    for k, v in (conf or {}).items():
        spark.conf.set(k, v)
    spark.sql("SET CATALOG spark_catalog")  # every case starts from the session default
    spark.sql("USE default")
    out = {"name": name, "conf": conf or {}, "statements": [record(spark, s) for s in statements]}
    for k in conf or {}:
        spark.conf.unset(k)
    return out


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-w1a-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db2")
    part = "CREATE TABLE o.db.{t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p)"
    seed = "INSERT INTO o.db.{t} VALUES (1,'a','x'),(2,'a','y'),(3,'b','z')"
    cases = []
    for mode in ("static", "dynamic"):
        t = f"ow_{mode}"
        cases.append(
            case(
                spark,
                f"insert_overwrite_{mode}_partitioned",
                [
                    part.format(t=t),
                    seed.format(t=t),
                    f"INSERT OVERWRITE o.db.{t} VALUES (4,'a','new')",
                    f"SELECT * FROM o.db.{t}",
                    f"INSERT OVERWRITE o.db.{t} PARTITION (p='b') SELECT 9, 'q'",
                    f"SELECT * FROM o.db.{t}",
                ],
                {"spark.sql.sources.partitionOverwriteMode": mode},
            )
        )
    cases.append(
        case(
            spark,
            "insert_overwrite_unpartitioned_and_column_list",
            [
                "CREATE TABLE o.db.flat (id INT, v STRING) USING iceberg",
                "INSERT INTO o.db.flat VALUES (1,'x'),(2,'y')",
                "INSERT OVERWRITE o.db.flat VALUES (7,'only')",
                "SELECT * FROM o.db.flat",
                "INSERT INTO o.db.flat (v, id) VALUES ('c', 8)",
                "INSERT INTO o.db.flat (id) VALUES (9)",
                "SELECT * FROM o.db.flat",
                "INSERT INTO o.db.flat VALUES (1)",
                "INSERT INTO o.db.flat VALUES (1,'a','b')",
                "INSERT INTO o.db.flat BY NAME SELECT 'n' AS v, 5 AS id",
                "INSERT INTO o.db.nope VALUES (1)",
            ],
        )
    )
    cases.append(
        case(
            spark,
            "use_catalog_namespace_names",
            [
                "CREATE TABLE o.db2.t2 (id INT) USING iceberg",
                "SELECT current_catalog(), current_schema()",
                "USE o.db2",
                "SELECT current_catalog(), current_schema()",
                "INSERT INTO t2 VALUES (1)",
                "INSERT INTO db2.t2 VALUES (2)",
                "INSERT INTO o.db2.t2 VALUES (3)",
                "SELECT * FROM t2",
                "SELECT * FROM db2.t2",
                "INSERT OVERWRITE t2 VALUES (10)",
                "SELECT * FROM o.db2.t2",
                "USE o",
                "SELECT current_catalog(), current_schema()",
                "INSERT INTO t2 VALUES (4)",
                "USE o.nosuchns",
                "USE nosuchcat.db",
                "USE nosuchcat",
                "SET CATALOG nosuchcat",
                "SELECT current_catalog()",
                "SET CATALOG spark_catalog",
                "SELECT current_catalog(), current_schema()",
                "SET CATALOG o",
                "SELECT current_catalog(), current_schema()",
                "SELECT current_catalog(), current_schema()",
            ],
        )
    )
    cases.append(
        case(
            spark,
            "default_catalog_config",
            [
                "SET spark.sql.defaultCatalog=o",
                "SELECT current_catalog()",
                "USE db2",
                "SELECT current_catalog(), current_schema()",
                "SELECT * FROM t2",
                "INSERT INTO t2 VALUES (5)",
            ],
        )
    )
    with open(os.path.join(out, "w1a-insert.json"), "w") as f:
        text = json.dumps(cases, indent=2, sort_keys=True).replace(os.path.join(out, "wh"), "<warehouse>")
        f.write(text + "\n")
    spark.stop()


if __name__ == "__main__":
    main()

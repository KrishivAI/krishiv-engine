# SPDX-License-Identifier: Apache-2.0
"""delta-spark 4.4.1 reads the Delta tables Krishiv's own action writer committed (DF-0b, step 2 of
``tests/scripts/delta_df0b_roundtrip.sh``).

For each table under ``<out>/delta`` this compares what Spark reads with what the kernel read back
(``KRISHIV-DF0B.json``): the version, column names and types, partition columns, the properties Krishiv set,
the protocol versions and table features, and the operations in the history. It compares the rows Spark reads
with the rows of the delta-spark oracle table the case started from (``<fixtures>/<oracle>``), renamed, filtered
and cast to the written table's types as the record says, so a rename, drop or widening that reads as NULLs
fails. Then Spark appends one row and reads the table again (the next writer must accept what Krishiv wrote).
It writes what Spark saw to ``SPARK-DF0B.json`` and exits non-zero on any difference. No expected value is
written by hand.

Usage: ``check_delta_df0b.py <out> <fixtures>``.
"""

import json
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Spark's simpleString of a type, for Krishiv's recorded Delta type names.
SPARK_NAMES = {"integer": "int", "long": "bigint", "short": "smallint", "byte": "tinyint"}


def spark_type(delta_type):
    # A nested type is recorded by its kind only (`struct`, `array`, `map`): compared through the rows.
    if isinstance(delta_type, str) and delta_type not in ("struct", "array", "map"):
        return SPARK_NAMES.get(delta_type, delta_type)
    return None


def rows(df: DataFrame):
    """The rows of ``df`` as sorted JSON texts (order-free, nested values included)."""
    return sorted(json.dumps(r.asDict(recursive=True), sort_keys=True, default=str) for r in df.collect())


def expected(spark, fixtures, want, written: DataFrame) -> DataFrame:
    """The oracle table's rows as the written table should read them."""
    oracle = spark.read.format("delta").load(os.path.join(fixtures, want["oracle"]))
    for old, new in want["renames"].items():
        oracle = oracle.withColumnRenamed(old, new)
    if want["filter"]:
        oracle = oracle.where(want["filter"])
    columns = []
    for f in written.schema.fields:
        source = F.col(f"`{f.name}`") if f.name in oracle.columns else F.lit(None)
        columns.append(source.cast(f.dataType).alias(f.name))
    return oracle.select(*columns)


def check(problems, name, what, krishiv, spark):
    if krishiv != spark:
        problems.append(f"{name}: {what}: Krishiv {krishiv!r}, Spark {spark!r}")


def main(out, fixtures):
    spark = (
        SparkSession.builder.appName("krishiv-df0b")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    with open(os.path.join(out, "KRISHIV-DF0B.json"), encoding="utf-8") as f:
        krishiv = json.load(f)
    seen = {}
    problems = []
    for name, want in sorted(krishiv.items()):
        path = os.path.join(out, "delta", name)
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0].asDict()
        df = spark.read.format("delta").load(path)
        history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").orderBy("version").collect()
        got = {
            "version": history[-1]["version"],
            "fields": [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields],
            "partitionColumns": list(detail["partitionColumns"]),
            "properties": dict(detail["properties"]),
            "minReaderVersion": detail["minReaderVersion"],
            "minWriterVersion": detail["minWriterVersion"],
            "tableFeatures": sorted(detail.get("tableFeatures") or []),
            "operations": [h["operation"] for h in history],
            "rows": df.count(),
        }

        check(problems, name, "version", want["version"], got["version"])
        check(problems, name, "columns", [f["name"] for f in want["fields"]], [f["name"] for f in got["fields"]])
        for w, g in zip(want["fields"], got["fields"], strict=False):  # lengths checked above
            t = spark_type(w["type"])
            if t is not None:
                check(problems, name, f"type of {w['name']}", t, g["type"])
        check(problems, name, "partition columns", want["partitionColumns"], got["partitionColumns"])
        for k, v in want["configuration"].items():
            check(problems, name, f"property {k}", v, got["properties"].get(k))
        check(problems, name, "minReaderVersion", want["minReaderVersion"], got["minReaderVersion"])
        check(problems, name, "minWriterVersion", want["minWriterVersion"], got["minWriterVersion"])
        if want["minWriterVersion"] >= 7:
            features = sorted(set(want["readerFeatures"]) | set(want["writerFeatures"]))
            check(problems, name, "table features", features, got["tableFeatures"])
        check(problems, name, "operations", want["operations"], got["operations"])
        got["rowValues"] = rows(df)
        want_rows = rows(expected(spark, fixtures, want, df))
        check(problems, name, "rows", want_rows, got["rowValues"])

        # The next writer accepts the table: Spark appends a row of NULLs and reads it back.
        row = spark.createDataFrame([tuple(None for _ in df.schema.fields)], df.schema)
        row.write.format("delta").mode("append").save(path)
        after = spark.read.format("delta").load(path).count()
        check(problems, name, "rows after Spark's append", got["rows"] + 1, after)
        got["rowsAfterAppend"] = after
        seen[name] = got
    with open(os.path.join(out, "SPARK-DF0B.json"), "w", encoding="utf-8") as f:
        json.dump(seen, f, indent=2, sort_keys=True, default=str)
    spark.stop()
    for p in problems:
        print(p, file=sys.stderr)
    if problems:
        sys.exit(1)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])

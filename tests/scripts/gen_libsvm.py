#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Spark 4.2 `libsvm` data source: inferred schema, rows, written text and refusals.

Runs against a Spark 4.2 Connect server, which writes and reads the files on its own file system:

    SPARK_HOME=<empty dir> uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' --with numpy \
        python tests/scripts/gen_libsvm.py sc://<host>:15002 > tests/fixtures/spark-4.2.0/libsvm.json
"""

import json
import re
import sys
import uuid
from typing import Any

from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StructField, StructType

# name, file lines, read options
READS = [
    ("basic", ["1.0 1:1.5 3:-2.0", "0.0 2:4.0"], {}),
    ("comments-blanks-spaces", ["# head", "", "   ", "  1 1:2   2:3  ", "  # indented", "-1 3:1e3"], {}),
    ("label-only", ["1", "0 1:1"], {}),
    ("special-values", ["NaN 1:Infinity 2:-Infinity 3:NaN", "1e300 1:-0.0 2:0 3:1d"], {}),
    ("num-features-larger", ["1 1:1"], {"numFeatures": "4"}),
    ("num-features-smaller", ["1 5:1"], {"numFeatures": "2"}),
    ("num-features-zero", ["1 3:1"], {"numFeatures": "0"}),
    ("dense", ["1 1:1.5 3:2", "0"], {"vectorType": "dense"}),
    ("vector-type-bad", ["1 1:1"], {"vectorType": "Dense"}),
    ("index-zero", ["1 0:1"], {}),
    ("index-descending", ["1 2:1 1:1"], {}),
    ("index-repeated", ["1 2:1 2:1"], {}),
    ("no-colon", ["1 5"], {}),
    ("bad-label", ["a 1:1"], {}),
    ("bad-value", ["1 1:x"], {}),
    ("tab-separated", ["1\t1:1"], {}),
    ("trailing-comment", ["1 1:1 # note"], {}),
    ("empty-file", [], {}),
    ("empty-file-num-features", [], {"numFeatures": "3"}),
]


def error(exc: Exception) -> dict:
    condition = getattr(exc, "getCondition", lambda: None)()
    message = str(exc).split("JVM stacktrace:")[0]
    # A task failure carries stage ids and a host name: keep only the cause.
    cause = re.search(r"\(TID \d+\) \([^)]*\): ([^\n]*)", message)
    if cause:
        message = cause[1]
    message = re.sub(r"krishiv-libsvm-[0-9a-f]{32}[^\s,;\"']*", "<path>", message)
    return {"condition": condition, "type": type(exc).__name__, "message": message[:600]}


def vector(v: Any) -> dict:
    if hasattr(v, "indices"):
        return {
            "sparse": True,
            "size": int(v.size),
            "indices": [int(i) for i in v.indices],
            "values": [repr(float(x)) for x in v.values],
        }
    return {"sparse": False, "values": [repr(float(x)) for x in v.values]}


def temp() -> str:
    return f"/tmp/krishiv-libsvm-{uuid.uuid4().hex}"


def read_case(spark: SparkSession, name: str, lines: list, options: dict) -> dict:
    path = temp()
    spark.createDataFrame([(x,) for x in lines], "value string").coalesce(1).write.text(path)
    case = {"name": name, "lines": lines, "options": options}
    try:
        df = spark.read.format("libsvm").options(**options).load(path)
        case["schema"] = json.loads(df.schema.json())
        case["rows"] = [{"label": repr(float(r.label)), "features": vector(r.features)} for r in df.collect()]
    except Exception as exc:
        case["error"] = error(exc)
    return case


def write_case(spark: SparkSession, name: str, df: DataFrame) -> dict:
    path = temp()
    case = {"name": name, "input_schema": json.loads(df.schema.json())}
    try:
        df.coalesce(1).write.format("libsvm").save(path)
        out = spark.read.text(path)
        case["lines"] = [r.value for r in out.collect()]
        files = out.select(F.input_file_name()).distinct().collect()
        case["suffixes"] = sorted({r[0][r[0].index(".", r[0].rindex("/")) :] for r in files})
    except Exception as exc:
        case["error"] = error(exc)
    return case


def main() -> None:
    spark = SparkSession.builder.remote(sys.argv[1]).getOrCreate()
    reads = [read_case(spark, *case) for case in READS]

    good = spark.createDataFrame(
        [
            (1.0, Vectors.sparse(4, [0, 2], [1.5, 0.0])),
            (-0.0, Vectors.dense([0.0, 2.0, -0.0])),
            (1e10, Vectors.dense([1e-7, 1e7, float("nan"), float("inf")])),
            (float("nan"), Vectors.sparse(3, [], [])),
        ],
        StructType([StructField("label", DoubleType()), StructField("features", VectorUDT())]),
    )
    writes = [
        write_case(spark, "vectors", good),
        write_case(spark, "other-names", good.toDF("y", "x")),
        write_case(spark, "one-column", good.select("label")),
        write_case(spark, "three-columns", good.withColumn("z", F.lit(1))),
        write_case(spark, "int-label", good.select(F.lit(7).alias("label"), "features")),
        write_case(spark, "swapped", good.select("features", "label")),
        write_case(spark, "array-features", spark.sql("SELECT 1.0D AS label, array(1.0D) AS features")),
        write_case(spark, "null-label", good.select(F.lit(None).cast("double").alias("label"), "features")),
    ]

    path = temp()
    good.coalesce(1).write.format("libsvm").save(path)
    projected = spark.read.format("libsvm").load(path).select("label")
    json.dump(
        {
            "spark_version": spark.version,
            "reads": reads,
            "writes": writes,
            "label_only_projection": [repr(float(r.label)) for r in projected.collect()],
        },
        sys.stdout,
        sort_keys=True,
        indent=0,
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()

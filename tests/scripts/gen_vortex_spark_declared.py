# SPDX-License-Identifier: Apache-2.0
"""What vortex-spark reads from a file when the user declares another type than the file's.

Reads the files ``gen_vortex_spark.py`` wrote in ``OUT`` and writes ``OUT/declared.json``: for each file and each
declared type of the column ``v``, the first four values as Spark shows them, or the class or message of the failure.
Run it as that script says, after it, with ``/scripts/gen_vortex_spark_declared.py /out`` as the program.
"""

import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import SparkSession

FILES = [
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "float",
    "double",
    "decimal_9_2",
    "decimal_38_10",
    "string",
    "binary",
    "date",
    "timestamp",
    "timestamp_ntz",
    "array",
    "struct",
    "map",
]
TYPES = [
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INT",
    "BIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL(9,2)",
    "DECIMAL(12,2)",
    "DECIMAL(9,3)",
    "DECIMAL(38,10)",
    "STRING",
    "BINARY",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP_NTZ",
]
NESTED = {
    "array": ["ARRAY<BIGINT>", "ARRAY<INT>", "ARRAY<STRING>"],
    "struct": [
        "STRUCT<a: BIGINT, b: STRING>",
        "STRUCT<b: STRING, a: BIGINT>",
        "STRUCT<a: BIGINT>",
        "STRUCT<b: STRING>",
        "STRUCT<A: BIGINT, B: STRING>",
        "STRUCT<a: BIGINT, b: STRING, c: INT>",
        "STRUCT<a: INT, b: STRING>",
    ],
    "map": ["MAP<STRING, BIGINT>", "MAP<STRING, INT>"],
}


def read(spark: SparkSession, out: str, name: str, ddl: str) -> object:
    plain = "hex(v)" if ddl == "BINARY" else "CAST(v AS STRING)"
    shown = "to_json(named_struct('v', v))" if "<" in ddl else plain
    try:
        df = spark.read.format("vortex").schema(f"id BIGINT, v {ddl}").load(os.path.join(out, f"{name}.vortex"))
        return [r[0] for r in df.orderBy("id").limit(4).selectExpr(shown).collect()]
    except Exception as e:  # each failure is part of the golden
        text = str(e)
        found = re.search(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", text)
        causes = re.findall(r"Caused by: ([^\n]+)", text)
        return {"class": found.group(1) if found else None, "cause": causes[-1][:200] if causes else text[:200]}


def main(out: str) -> None:
    spark = (
        SparkSession.builder.master("local[4]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    pairs = [(f, t) for f in FILES for t in TYPES + NESTED.get(f, [])]
    with ThreadPoolExecutor(4) as pool:
        got = list(pool.map(lambda p: read(spark, out, *p), pairs))
    cases: dict = {f: {} for f in FILES}
    for (f, t), g in zip(pairs, got, strict=True):
        cases[f][t] = g
    with open(os.path.join(out, "declared.json"), "w", encoding="utf-8") as f:
        json.dump({"spark": spark.version, "cases": cases}, f, indent=1, ensure_ascii=False)
        f.write("\n")


if __name__ == "__main__":
    main(sys.argv[1])

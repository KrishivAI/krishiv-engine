# SPDX-License-Identifier: Apache-2.0
"""Vortex files written by vortex-spark, and what Spark reads from them.

One file per type (``OUT/<case>.vortex``), so that a type vortex-spark refuses does not hide the others, and
``OUT/spark.json``: for each case the DDL type written, the schema Spark infers from the file and every value as Spark
reads it, or the step that failed with the error's class and message. Values are text made by Spark itself (``CAST``,
``hex`` or ``to_json``), so the test compares no Python formatting. The session time zone is UTC.

Run it from the repository root, once per Spark version (``V=4.3.0`` and ``V=4.2.0``; Hadoop's login needs a name
for the user id, hence the mounted ``/etc/passwd``)::

    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v /etc/passwd:/etc/passwd:ro \\
        -v "$PWD/tests/scripts:/scripts:ro" -v "$PWD/tests/fixtures/vortex-spark-0.97.0/spark-$V:/out" \\
        --entrypoint /opt/spark/bin/spark-submit apache/spark:$V \\
        --jars $M/vortex-spark-4.0_2.13-0.97.0-all.jar --conf spark.sql.timeType.enabled=true \\
        /scripts/gen_vortex_spark.py /out

with ``M=https://repo1.maven.org/maven2/dev/vortex/vortex-spark-4.0_2.13/0.97.0``. The ``all`` jar is
needed: ``--packages`` resolves the thin one, which lacks the relocated Arrow classes.
"""

import glob
import json
import os
import shutil
import sys

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession

ROWS = 40

# name, DDL type, expression over `id` (0 to ROWS - 1), how the value is shown as text
TEXT, HEX, JSON = "CAST(v AS STRING)", "hex(v)", "to_json(named_struct('v', v))"
TS = "TIMESTAMP '2024-03-10 01:30:00.123456' + make_interval(0,0,0,0,CAST(id AS INT),0,0)"
CASES = [
    ("boolean", "BOOLEAN", "id % 2 = 0", TEXT),
    ("tinyint", "TINYINT", "id - 20", TEXT),
    ("smallint", "SMALLINT", "id * 800 - 16000", TEXT),
    ("int", "INT", "id * 100000000 - 2000000000", TEXT),
    ("bigint", "BIGINT", "(id - 20) * 450000000000000000", TEXT),
    ("float", "FLOAT", "CASE id WHEN 1 THEN 'NaN' WHEN 2 THEN '-Infinity' ELSE id * 1.25 END", TEXT),
    ("double", "DOUBLE", "CASE id WHEN 1 THEN 'NaN' WHEN 2 THEN '-Infinity' ELSE id * 1.1 END", TEXT),
    ("decimal_9_2", "DECIMAL(9,2)", "id * 12345.67 - 200000", TEXT),
    ("decimal_18_3", "DECIMAL(18,3)", "id * 12345678901.234 - 1", TEXT),
    ("decimal_38_10", "DECIMAL(38,10)", "id * 1234567890123456789.0123456789 - 1", TEXT),
    ("string", "STRING", "CASE id WHEN 1 THEN '' WHEN 2 THEN 'é😀' ELSE concat('value ', id) END", TEXT),
    ("string_long", "STRING", "repeat(concat('long ', id, ' '), 20)", TEXT),
    ("char", "CHAR(8)", "concat('c', id)", TEXT),
    ("varchar", "VARCHAR(8)", "concat('v', id)", TEXT),
    ("binary", "BINARY", "unhex(concat('00FF', lpad(hex(id), 2, '0')))", HEX),
    ("date", "DATE", "DATE '1969-12-20' + CAST(id AS INT)", TEXT),
    ("timestamp", "TIMESTAMP", TS, TEXT),
    (
        "timestamp_before_1970",
        "TIMESTAMP",
        "TIMESTAMP '1901-01-01 00:00:00.000001' + make_dt_interval(CAST(id * 600 AS INT))",
        TEXT,
    ),
    ("timestamp_ntz", "TIMESTAMP_NTZ", TS.replace("TIMESTAMP ", "TIMESTAMP_NTZ "), TEXT),
    ("interval_ym", "INTERVAL YEAR TO MONTH", "make_ym_interval(0, CAST(id AS INT))", TEXT),
    ("interval_dt", "INTERVAL DAY TO SECOND", "make_dt_interval(CAST(id AS INT), 1, 2, 3.5)", TEXT),
    ("time", "TIME(6)", "TIME '01:02:03.000004'", TEXT),
    ("void", "VOID", "NULL", TEXT),
    ("array", "ARRAY<BIGINT>", "IF(id = 1, array(), array(id, NULL, id + 1))", JSON),
    ("array_nested", "ARRAY<ARRAY<STRING>>", "array(array(concat('a', id)), NULL, array())", JSON),
    ("struct", "STRUCT<a: BIGINT, b: STRING>", "named_struct('a', id, 'b', IF(id % 2 = 0, NULL, 'x'))", JSON),
    (
        "struct_nested",
        "STRUCT<s: STRUCT<d: DATE>>",
        "named_struct('s', named_struct('d', date_add(DATE '2024-01-01', CAST(id AS INT))))",
        JSON,
    ),
    ("map", "MAP<STRING, BIGINT>", "map(concat('k', id), id, 'n', NULL)", JSON),
    ("variant", "VARIANT", "parse_json(concat('{\"a\":', id, '}'))", JSON),
]


def failure(step: str, e: Exception) -> dict:
    """What failed, without the Java stack trace."""
    condition = e.getCondition() if isinstance(e, PySparkException) else None
    text = str(e).split("\n\tat ")[0].split("\nJVM stacktrace")[0]
    return {"failed": step, "exception": type(e).__name__, "condition": condition, "message": text[:600]}


def write_one(df: DataFrame, tmp: str, target: str) -> None:
    """Writes `df` as the one Vortex file `target`."""
    shutil.rmtree(tmp, ignore_errors=True)
    df.coalesce(1).write.format("vortex").mode("overwrite").save(tmp)
    files = [p for p in glob.glob(os.path.join(tmp, "**"), recursive=True) if p.endswith(".vortex")]
    if len(files) != 1:
        raise RuntimeError(f"expected one Vortex file, found {sorted(map(os.path.basename, files))}")
    shutil.copyfile(files[0], target)


def run(spark: SparkSession, out: str) -> dict:
    tmp, cases = "/tmp/vortex_case", {}
    for name, ddl, expr, shown in CASES:
        target = os.path.join(out, f"{name}.vortex")
        got = {"type": ddl}
        cases[name] = got
        step = "create"
        try:
            # every fifth value is NULL; `id` keeps the row order checkable
            value = f"CAST(IF(id % 5 = 4, NULL, {expr}) AS {ddl})"
            df = spark.sql(f"SELECT id, {value} AS v FROM range(0, {ROWS}, 1, 1)")
            step = "write"
            write_one(df, tmp, target)
            step = "read"
            back = spark.read.format("vortex").load(target)
            got["schema"] = json.loads(back.schema.json())
            rows = back.selectExpr("id", f"{shown} AS t").orderBy("id").collect()
            if [r.id for r in rows] != list(range(ROWS)):
                raise RuntimeError(f"{name}: ids differ")
            got["values"] = [r.t for r in rows]
        except Exception as e:  # each failure is part of the golden
            got.update(failure(step, e))
    return cases


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    result = {"spark": spark.version, "vortex": "0.97.0", "rows": ROWS, "cases": run(spark, out)}
    with open(os.path.join(out, "spark.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=1, ensure_ascii=False)
        f.write("\n")
    for name, case in result["cases"].items():
        print(name, "ok" if "values" in case else (case["failed"], case["message"][:150]))


if __name__ == "__main__":
    main()

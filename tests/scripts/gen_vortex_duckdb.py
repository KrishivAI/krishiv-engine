# SPDX-License-Identifier: Apache-2.0
"""Vortex files written by DuckDB's `vortex` extension, and what Spark reads from them with vortex-spark.

Two steps, from the repository root. The first writes ``OUT/<case>.vortex``, one file per type, and ``OUT/duckdb.json``:
the versions, and for each case the DuckDB type or the error of the write::

    uv run --no-project --python 3.13 --with duckdb==2.0.1 python tests/scripts/gen_vortex_duckdb.py write OUT

The second, once per Spark version, writes ``OUT/spark-<version>.json`` in the form of ``gen_vortex_spark.py``: the
schema and every value as Spark shows it, or the step that failed, then what a declared schema reads. Run it as that
script says, with ``OUT`` mounted at ``/out`` and ``/scripts/gen_vortex_duckdb.py read /out`` as the program.
"""

import json
import os
import re
import sys
from typing import Any

ROWS = 40

# name, DuckDB type, expression over `id` (0 to ROWS - 1)
TS = "TIMESTAMP '2024-03-10 01:30:00.123456' + to_hours(id)"
CASES = [
    ("boolean", "BOOLEAN", "id % 2 = 0"),
    ("tinyint", "TINYINT", "id - 20"),
    ("smallint", "SMALLINT", "id * 800 - 16000"),
    ("int", "INTEGER", "id * 100000000 - 2000000000"),
    ("bigint", "BIGINT", "(id - 20) * 450000000000000000"),
    ("hugeint", "HUGEINT", "id"),
    ("utinyint", "UTINYINT", "id + 210"),
    ("usmallint", "USMALLINT", "id + 65490"),
    ("uinteger", "UINTEGER", "id + 4294967250"),
    ("ubigint", "UBIGINT", "id + 18446744073709551570::UBIGINT"),
    ("float", "FLOAT", "CASE id WHEN 1 THEN 'NaN'::FLOAT WHEN 2 THEN '-Infinity'::FLOAT ELSE id * 1.25 END"),
    ("double", "DOUBLE", "CASE id WHEN 1 THEN 'NaN'::DOUBLE WHEN 2 THEN '-Infinity'::DOUBLE ELSE id * 1.1 END"),
    ("decimal_4_1", "DECIMAL(4,1)", "id * 12.5 - 200"),
    ("decimal_9_2", "DECIMAL(9,2)", "id * 12345.67 - 200000"),
    ("decimal_18_3", "DECIMAL(18,3)", "id * 12345678901.234 - 1"),
    ("decimal_38_10", "DECIMAL(38,10)", "id * 1234567890123456789.0123456789 - 1"),
    ("varchar", "VARCHAR", "CASE id WHEN 1 THEN '' WHEN 2 THEN 'é😀' ELSE concat('value ', id) END"),
    ("varchar_long", "VARCHAR", "repeat(concat('long ', id, ' '), 20)"),
    ("enum", "ENUM('a', 'b', 'c')", "CASE id % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END"),
    ("uuid", "UUID", "concat('00000000-0000-4000-8000-', lpad(id::VARCHAR, 12, '0'))"),
    ("blob", "BLOB", "unhex(concat('00FF', printf('%02X', id)))"),
    ("bit", "BIT", "'101'"),
    ("date", "DATE", "DATE '1969-12-20' + id::INTEGER"),
    ("time", "TIME", "TIME '01:02:03.000004'"),
    ("timestamp_s", "TIMESTAMP_S", TS),
    ("timestamp_ms", "TIMESTAMP_MS", TS),
    ("timestamp", "TIMESTAMP", TS),
    ("timestamp_ns", "TIMESTAMP_NS", TS),
    # digits below a microsecond, on both sides of 1970
    ("timestamp_ns_digits", "TIMESTAMP_NS", "make_timestamp_ns((id - 20) * 86400000000000 + id * 111 + 1)"),
    ("timestamptz", "TIMESTAMPTZ", "(TIMESTAMP '2024-03-10 01:30:00.123456' + to_hours(id)) AT TIME ZONE 'UTC'"),
    ("interval", "INTERVAL", "to_days(id::INTEGER)"),
    ("list", "BIGINT[]", "CASE id WHEN 1 THEN [] ELSE [id, NULL, id + 1] END"),
    ("list_nested", "VARCHAR[][]", "[[concat('a', id)], NULL, []]"),
    ("array", "BIGINT[2]", "[id, id + 1]"),
    ("struct", "STRUCT(a BIGINT, b VARCHAR)", "{'a': id, 'b': CASE WHEN id % 2 = 0 THEN NULL ELSE 'x' END}"),
    ("list_unsigned", "UINTEGER[]", "[id]"),
    ("struct_time", "STRUCT(t TIME)", "{'t': TIME '01:02:03'}"),
    ("struct_timestamp_ns", "STRUCT(t TIMESTAMP_NS)", "{'t': make_timestamp_ns((id - 20) * 86400000000000 + 999)}"),
    ("map", "MAP(VARCHAR, BIGINT)", "MAP {concat('k', id): id}"),
]

# case, declared schemas that keep the column Spark cannot infer
DECLARED = {
    "utinyint": ["id BIGINT, v SMALLINT", "id BIGINT, v TINYINT"],
    "uinteger": ["id BIGINT, v BIGINT", "id BIGINT, v INT"],
    "ubigint": ["id BIGINT, v DECIMAL(20,0)", "id BIGINT, v BIGINT"],
    "uuid": ["id BIGINT, v BINARY", "id BIGINT, v STRING"],
    "array": ["id BIGINT, v ARRAY<BIGINT>"],
}


def write(out: str) -> None:
    import duckdb

    con = duckdb.connect(config={"extension_directory": os.environ.get("DUCKDB_EXTENSIONS", "/tmp/duckdb_ext")})
    con.execute("INSTALL vortex")
    con.execute("LOAD vortex")
    con.execute("SET TimeZone = 'UTC'")
    query = "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'vortex'"
    ((extension,),) = con.execute(query).fetchall()
    cases = {}
    for name, ddl, expr in CASES:
        target = os.path.join(out, f"{name}.vortex")
        cases[name] = {"type": ddl}
        # every fifth value is NULL; `id` keeps the row order checkable
        rows = f"SELECT id, CAST(CASE WHEN id % 5 = 4 THEN NULL ELSE {expr} END AS {ddl}) AS v FROM range({ROWS}) t(id)"
        con.execute(rows).fetchall()  # an error in the query is a mistake here, not a golden
        try:
            con.execute(f"COPY ({rows}) TO '{target}' (FORMAT vortex)")
        except duckdb.Error as e:
            cases[name]["failed"] = str(e).split("\n")[0]
            if os.path.exists(target):
                os.remove(target)
    save(out, "duckdb.json", {"duckdb": duckdb.__version__, "extension": extension, "rows": ROWS, "cases": cases})


def shown(kind: object) -> str:
    """How Spark shows a value of the JSON type `kind` as text."""
    if isinstance(kind, dict):
        return "to_json(named_struct('v', v))"
    return "hex(v)" if kind == "binary" else "CAST(v AS STRING)"


def declared(spark, target: str, ddl: str) -> dict:
    """The first rows of `target` read with the schema `ddl`, or the failure."""
    from gen_vortex_spark import failure

    try:
        rows = spark.read.format("vortex").schema(ddl).load(target).orderBy("id").limit(3).collect()
        return {"values": [[str(v) for v in r] for r in rows]}
    except Exception as e:  # each failure is part of the golden
        got = failure("read", e)
        # the number of the Java object differs from run to run
        got["message"] = re.sub(r"^An error occurred while calling o\d+\.\w+\.\s*:\s*", "", got["message"])
        return got


def read(out: str) -> None:
    from pyspark.sql import SparkSession

    from gen_vortex_spark import failure

    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    cases = {}
    for name, ddl, _ in CASES:
        target = os.path.join(out, f"{name}.vortex")
        if not os.path.exists(target):
            continue
        got: dict[str, Any] = {"type": ddl}
        cases[name] = got
        step = "schema"
        try:
            back = spark.read.format("vortex").load(target)
            got["schema"] = json.loads(back.schema.json())
            step = "read"
            kind = got["schema"]["fields"][1]["type"]
            rows = back.selectExpr("id", f"{shown(kind)} AS t").orderBy("id").collect()
            if [r.id for r in rows] != list(range(ROWS)):
                raise RuntimeError(f"{name}: ids differ")
            got["values"] = [r.t for r in rows]
        except Exception as e:  # each failure is part of the golden
            got.update(failure(step, e))
        if got.get("failed") == "schema":
            # whether a declared schema gets past the refusal: without the column, and with it
            for ddl in ["id BIGINT", *DECLARED.get(name, [])]:
                got.setdefault("declared", {})[ddl] = declared(spark, target, ddl)
    result = {"spark": spark.version, "vortex": "0.97.0", "rows": ROWS, "cases": cases}
    save(out, f"spark-{spark.version}.json", result)


def save(out: str, name: str, result: dict) -> None:
    with open(os.path.join(out, name), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=1, ensure_ascii=False)
        f.write("\n")
    for case, got in result["cases"].items():
        print(case, got["type"], (got["failed"], got.get("message", "")[:200]) if "failed" in got else "ok")


if __name__ == "__main__":
    {"write": write, "read": read}[sys.argv[1]](sys.argv[2])

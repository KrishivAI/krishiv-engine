#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixture of `from_json`, `from_csv` and `from_xml` called with a schema object (SC-06).

Each case is a PySpark expression over one string column `s` (names `F`, `T` in scope) or one SQL text. A REAL
Spark run evaluates it in UTC and the fixture records the column type (`simpleString`), its nullability and the row
as `to_json(struct(r), map('ignoreNullFields', 'false'))`, or the error condition and SQLSTATE. The same
expressions are replayed against the `krishiv` package by `python/tests/test_from_schema.py`.

Usage (from repo root; the containers are removed afterwards):

    python3 tests/scripts/gen_from_schema_goldens.py --versions 3.5.9 4.0.0 4.1.0 4.2.0 4.3.0
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

GENERATOR = "tests/scripts/gen_from_schema_goldens.py"
OUT = Path("python/tests/fixtures/from_schema.json")

STRUCT = 'T.StructType([T.StructField("a", T.IntegerType()), T.StructField("b", T.StringType())])'
JSON_DOC = '{"a":1,"b":"x"}'
XML_DOC = "<r><a>1</a><b>x</b></r>"


def expr_cases() -> list[dict]:
    out: list[dict] = []

    def case(name: str, doc: str, expr: str) -> None:
        out.append({"id": name, "input": doc, "expr": expr})

    fj = 'F.from_json("s", {})'.format
    case("json_struct", JSON_DOC, fj(STRUCT))
    case("json_struct_column_arg", JSON_DOC, f'F.from_json(F.col("s"), {STRUCT})')
    case(
        "json_struct_options",
        '{"a":"01/02/2024"}',
        'F.from_json("s", T.StructType([T.StructField("a", T.DateType())]), {"dateFormat": "dd/MM/yyyy"})',
    )
    case("json_struct_failfast", "nope", f'F.from_json("s", {STRUCT}, {{"mode": "FAILFAST"}})')
    case("json_struct_malformed", "nope", fj(STRUCT))
    case("json_array_of_struct", '[{"a":1,"b":"x"},{"a":2}]', fj(f"T.ArrayType({STRUCT})"))
    case("json_array_of_int", "[1,2,null]", fj("T.ArrayType(T.IntegerType())"))
    case("json_array_not_null_element", "[1,null]", fj("T.ArrayType(T.IntegerType(), False)"))
    case("json_map", '{"k":1,"l":null}', fj("T.MapType(T.StringType(), T.IntegerType())"))
    case("json_map_of_struct", '{"k":{"a":1,"b":"x"}}', fj(f"T.MapType(T.StringType(), {STRUCT})"))
    case(
        "json_nested",
        '{"n":{"xs":[{"a":1,"b":"x"}],"m":{"k":[1]}}}',
        f'F.from_json("s", T.StructType([T.StructField("n", T.StructType(['
        f'T.StructField("xs", T.ArrayType({STRUCT})), '
        'T.StructField("m", T.MapType(T.StringType(), T.ArrayType(T.LongType())))]))]))',
    )
    case(
        "json_not_nullable_field", "{}", 'F.from_json("s", T.StructType([T.StructField("a", T.IntegerType(), False)]))'
    )
    case(
        "json_quoted_names",
        '{"a b":1,"x.y":2,"q`r":3}',
        'F.from_json("s", T.StructType([T.StructField(n, T.IntegerType()) for n in ["a b", "x.y", "q`r"]]))',
    )
    case(
        "json_primitive_types",
        '{"d":"1.50","t":"2024-01-02T03:04:05Z","n":"2024-01-02T03:04:05","b":"aGk="}',
        'F.from_json("s", T.StructType([T.StructField("d", T.DecimalType(10, 2)), '
        'T.StructField("t", T.TimestampType()), T.StructField("n", T.TimestampNTZType()), '
        'T.StructField("b", T.BinaryType())]))',
    )
    case(
        "json_field_metadata",
        JSON_DOC,
        'F.from_json("s", T.StructType([T.StructField("a", T.IntegerType(), True, {"comment": "c"})]))',
    )
    case("json_empty_struct", JSON_DOC, fj("T.StructType([])"))
    case("json_atomic_schema", "1", fj("T.IntegerType()"))
    case("json_map_int_key", '{"1":2}', fj("T.MapType(T.IntegerType(), T.IntegerType())"))
    case("json_text_of_struct", JSON_DOC, f'F.from_json("s", {STRUCT}.json())')
    case("json_text_of_array", "[1]", 'F.from_json("s", T.ArrayType(T.IntegerType()).json())')
    case("json_text_lit_column", JSON_DOC, f'F.from_json("s", F.lit({STRUCT}.json()))')
    case("json_text_invalid", JSON_DOC, 'F.from_json("s", \'{"type":"struct"\')')
    case("json_int_schema_arg", JSON_DOC, 'F.from_json("s", 3)')

    case("csv_struct", "1,x", f'F.from_csv("s", {STRUCT})')
    case("csv_array", "1,2", 'F.from_csv("s", T.ArrayType(T.IntegerType()))')
    case("csv_json_text", "1,x", f'F.from_csv("s", {STRUCT}.json())')
    case("csv_ddl_text", "1,x", 'F.from_csv("s", "a int, b string")')
    case("csv_simple_string", "1,x", f'F.from_csv("s", {STRUCT}.simpleString())')

    case("xml_struct", XML_DOC, f'F.from_xml("s", {STRUCT})')
    case("xml_array", XML_DOC, f'F.from_xml("s", T.ArrayType({STRUCT}))')
    case("xml_map", XML_DOC, 'F.from_xml("s", T.MapType(T.StringType(), T.StringType()))')
    case("xml_json_text", XML_DOC, f'F.from_xml("s", {STRUCT}.json())')
    case("xml_ddl_text", XML_DOC, 'F.from_xml("s", "a int, b string")')
    return out


def sql_cases() -> list[dict]:
    schema = '{"type":"struct","fields":[{"name":"a","type":"integer","nullable":true,"metadata":{}}]}'
    return [
        {"id": f"sql_{fn}_json_schema", "input": doc, "sql": f"select {fn}(s, '{schema}') as r from t"}
        for fn, doc in [("from_json", JSON_DOC), ("from_csv", "1"), ("from_xml", XML_DOC)]
    ]


# Runs inside the container; it prints one `@@`-line per case.
RUNNER = r"""
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
for case in json.load(open("/tmp/krishiv_cases.json")):
    try:
        df = spark.createDataFrame([(case["input"],)], "s string")
        if "sql" in case:
            df.createOrReplaceTempView("t")
            out = spark.sql(case["sql"])
        else:
            out = df.select(eval(case["expr"]).alias("r"))
        field = out.schema["r"]
        row = out.select(F.to_json(F.struct("r"), {"ignoreNullFields": "false"})).first()[0]
        got = {"type": field.dataType.simpleString(), "nullable": field.nullable, "row": row}
    except Exception as e:
        name = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        state = getattr(e, "getSqlState", None)
        got = {"error": name() if name else type(e).__name__, "sqlState": state() if state else None}
    print("@@" + json.dumps({"id": case["id"], "got": got}), flush=True)
"""


def run(version: str, cases: list[dict]) -> dict:
    name = f"krishiv-schema-probe-{version.replace('.', '')}"
    image = f"apache/spark:{version}"
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", name, "--memory", "4g", image, "sleep", "1800"],
        check=True,
        capture_output=True,
    )
    try:
        for path, text in [("/tmp/krishiv_cases.json", json.dumps(cases)), ("/tmp/krishiv_run.py", RUNNER)]:
            subprocess.run(
                ["docker", "exec", "-i", name, "sh", "-c", f"cat > {path}"], input=text, text=True, check=True
            )
        done = subprocess.run(
            ["docker", "exec", name, "/opt/spark/bin/spark-submit", "--master", "local[1]", "/tmp/krishiv_run.py"],
            capture_output=True,
            text=True,
            timeout=1200,
            check=True,
        )
    finally:
        subprocess.run(["docker", "stop", name], check=False, capture_output=True)
    got = {}
    for line in done.stdout.splitlines():
        if line.startswith("@@"):
            item = json.loads(line[2:])
            got[item["id"]] = item["got"]
    missing = [c["id"] for c in cases if c["id"] not in got]
    if missing:
        raise SystemExit(f"{version}: no result for {missing}")
    return got


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--versions", nargs="+", default=["3.5.9", "4.0.0", "4.1.0", "4.2.0", "4.3.0"])
    args = parser.parse_args()
    cases = expr_cases() + sql_cases()
    results = {v: run(v, cases) for v in args.versions}
    for case in cases:
        case["spark"] = {v: results[v][case["id"]] for v in args.versions}
    doc = {"generator": GENERATOR, "cases": cases}
    OUT.write_text(json.dumps(doc, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

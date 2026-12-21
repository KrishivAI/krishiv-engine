#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes tests/fixtures/spark-4.2.0/connect-approx-quantile.json: Spark 4.2.0's answers for Spark
Connect's `StatApproxQuantile` relation (relation 105, PySpark's `df.approxQuantile`).

The script starts a Spark Connect server (`local[1]`, so every input is one partition and the
Greenwald-Khanna summaries are deterministic) inside the pinned image and talks to it with the real
PySpark 4.2 Connect client. Every expected value is that server's answer:

- `relation`: the relation is sent as is (no client-side argument checks); the Arrow schema, the
  rows and the analyzed schema are recorded, or the error.
- `percentile_approx` (success cases): `percentile_approx(cast(c AS DOUBLE), probs, accuracy)` per
  column over the same input (`truncated_*`: the same with a truncating 1 / relative_error, where that
  differs), with `accuracy` = ceil(1 / relative_error) capped at 2^31-1 (2^31-1
  for 0), once over all rows and once with NaN filtered out. SQL NULL is JSON null.
- `client`: what `df.approxQuantile(...)` itself returns or raises.

Error messages are recorded up to their first line (Spark appends a plan with expression ids).
Doubles are recorded as Python `repr` strings ("nan", "inf", "-0.0"), so they are bit exact.

Run from the repository root, with the client's Python dependencies outside the image:

    uv pip install --python-version 3.10 --python-platform x86_64-manylinux_2_28 --target "$DEPS" \\
        grpcio grpcio-status googleapis-common-protos pandas pyarrow numpy protobuf zstandard
    out=$(mktemp -d) && chmod 777 "$out"
    docker run --rm -v "$PWD:/repo:ro" -v "$DEPS:/deps:ro" -v "$out:/out" \\
        -e PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/deps \\
        apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 \\
        python3 /repo/tests/scripts/gen_connect_approx_quantile_goldens.py /out/connect-approx-quantile.json \\
      && cp "$out/connect-approx-quantile.json" tests/fixtures/spark-4.2.0/
    rm -rf "$out"
"""

import json
import math
import socket
import subprocess
import sys
import time
from typing import Any

from pyspark.sql.connect import plan as P
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.session import SparkSession

INT_MAX = 2147483647


def values(sql_type, items):
    rows = ", ".join(f"(CAST({v} AS {sql_type}))" for v in items)
    return f"SELECT * FROM VALUES {rows} AS t(c)"


def doubles(*items):
    return values("DOUBLE", ["NULL" if v is None else f"'{v}'" for v in items])


INT = values("INT", [7, 1, 9, 3, 5, 10, 2, 8, 6, 4])
LONG = values("BIGINT", [9007199254740993, -9223372036854775808, 9223372036854775807, 0, 42])
FLOAT = values("FLOAT", ["0.1", "0.2", "0.3", "1.7", "2.5"])
DOUBLE = doubles(0.1, 0.2, 0.3, 1.7, 2.5)
DECIMAL = values("DECIMAL(38,18)", ["0.1", "1.000000000000000001", "-2.5", "12345678901234567890.123456789", "3"])
NULLS = doubles(None, 3, None, 1, 2)
NAN = doubles("NaN", 3, "NaN", 1, 2)
ALL_NULL = doubles(None, None, None)
ALL_NAN = doubles("NaN", "NaN")
EMPTY = "SELECT CAST(1 AS DOUBLE) AS c WHERE false"
INF = doubles("Infinity", 1, "-Infinity", 2, "NaN")
ZEROS_NP = doubles("-0.0", "0.0")
ZEROS_SIGNED = doubles("0.0", "-0.0")
MULTI = """SELECT * FROM VALUES
  (1, 10.0D, CAST(NULL AS DOUBLE), 'x'), (2, double('NaN'), NULL, 'y'), (3, 30.0D, NULL, 'z'),
  (4, NULL, NULL, 'w'), (5, 50.0D, NULL, 'v') AS t(a, b, n, s)"""
R100 = "SELECT CAST(id AS DOUBLE) AS c FROM range(1, 101, 1, 1)"
R1000 = "SELECT CAST(id AS DOUBLE) AS c FROM range(1, 1001, 1, 1)"
TYPED = """SELECT CAST(1 AS TINYINT) AS ti, CAST(2 AS SMALLINT) AS si, 'a' AS s, true AS b,
  DATE'2020-01-01' AS d, TIMESTAMP'2020-01-01 00:00:00' AS ts, X'01' AS bin, array(1) AS arr,
  NULL AS v, INTERVAL '1' YEAR AS ym, INTERVAL '1' DAY AS dt, named_struct('x', 1.5D) AS st,
  3.5D AS `do.t`, 4.5D AS Mixed"""

P5 = [0.0, 0.25, 0.5, 0.75, 1.0]
GRID = [0.0, 0.005, 0.01, 0.011, 0.1, 0.2, 0.25, 0.251, 0.3, 0.33, 0.34, 0.5, 0.66, 0.7, 0.749, 0.75, 0.9, 0.99, 1.0]

CASES = []


def add(name, sql, cols, probs, err):
    CASES.append({"name": name, "input": sql, "cols": cols, "probabilities": probs, "relative_error": err})


for n, sql in [
    ("int", INT),
    ("long", LONG),
    ("float", FLOAT),
    ("double", DOUBLE),
    ("decimal", DECIMAL),
    ("nulls", NULLS),
    ("nan", NAN),
    ("all_null", ALL_NULL),
    ("all_nan", ALL_NAN),
    ("empty_input", EMPTY),
    ("infinities", INF),
    ("zeros_neg_first", ZEROS_NP),
    ("zeros_pos_first", ZEROS_SIGNED),
]:
    add(n, sql, ["c"], P5, 0.0)
for label, e in [
    ("0", 0.0),
    ("1e-12", 1e-12),
    ("0.01", 0.01),
    ("0.1", 0.1),
    ("0.25", 0.25),
    ("0.3", 0.3),
    ("0.4", 0.4),
    ("0.5", 0.5),
    ("0.7", 0.7),
    ("1", 1.0),
    ("1.5", 1.5),
    ("100", 100.0),
    ("inf", math.inf),
    ("nan", math.nan),
]:
    add(f"range100_err_{label}", R100, ["c"], GRID, e)
for label, e in [("0", 0.0), ("0.01", 0.01), ("0.03", 0.03), ("0.25", 0.25)]:
    add(f"range1000_err_{label}", R1000, ["c"], GRID, e)
add("multi", MULTI, ["a", "b", "n"], [0.5, 0.0, 1.0], 0.0)
add("multi_err_0.25", MULTI, ["b", "a"], [0.1, 0.5, 0.9], 0.25)
add("unsorted_duplicate_probs", INT, ["c"], [0.9, 0.1, 0.9, 0.5], 0.0)
add("duplicate_columns", MULTI, ["a", "a"], [0.5], 0.0)
add("case_insensitive_column", TYPED, ["mixed"], [0.5], 0.0)
add("dotted_column_quoted", TYPED, ["`do.t`"], [0.5], 0.0)
add("dotted_column_unquoted", TYPED, ["do.t"], [0.5], 0.0)
add("nested_field", TYPED, ["st.x"], [0.5], 0.0)
add("tinyint_smallint", TYPED, ["ti", "si"], [0.5], 0.0)
for c, name in [
    ("s", "string"),
    ("b", "boolean"),
    ("d", "date"),
    ("ts", "timestamp"),
    ("bin", "binary"),
    ("arr", "array"),
    ("v", "void"),
    ("ym", "year_month_interval"),
    ("dt", "day_time_interval"),
    ("st", "struct"),
]:
    add(f"non_numeric_{name}", TYPED, [c], [0.5], 0.0)
add("non_numeric_second", MULTI, ["a", "s"], [0.5], 0.0)
add("unknown_column", MULTI, ["nope"], [0.5], 0.0)
add("unknown_column_after_non_numeric", MULTI, ["s", "nope"], [0.5], 0.0)
add("star_column", MULTI, ["*"], [0.5], 0.0)
add("probability_below_0", INT, ["c"], [-0.1], 0.0)
add("probability_above_1", INT, ["c"], [0.5, 1.1], 0.0)
add("probability_nan", INT, ["c"], [math.nan], 0.0)
add("probability_bad_empty_input", EMPTY, ["c"], [1.1], 0.0)
add("negative_relative_error", INT, ["c"], [0.5], -0.1)
add("negative_zero_relative_error", INT, ["c"], [0.5], -0.0)
add("negative_error_and_bad_probability", INT, ["c"], [2.0], -1.0)
add("bad_probability_and_unknown_column", INT, ["nope"], [2.0], 0.0)
add("negative_error_and_unknown_column", INT, ["nope"], [0.5], -1.0)
add("bad_probability_and_non_numeric", MULTI, ["s"], [2.0], 0.0)
add("negative_error_and_non_numeric", MULTI, ["s"], [0.5], -1.0)
add("inf_error_and_non_numeric", MULTI, ["s"], [0.5], math.inf)
add("inf_error_and_empty_columns", INT, [], [0.5], math.inf)
add("inf_error_and_empty_probabilities", INT, ["c"], [], math.inf)
add("inf_error_empty_input", EMPTY, ["c"], [0.5], math.inf)
add("empty_probabilities", INT, ["c"], [], 0.0)
add("empty_probabilities_all_null", ALL_NULL, ["c"], [], 0.0)
add("empty_probabilities_multi", MULTI, ["a", "n"], [], 0.0)
add("empty_columns", INT, [], [0.5], 0.0)
add("empty_columns_empty_probabilities", INT, [], [], 0.0)


def render(v):
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return [render(x) for x in v]
    return v


def error(e):
    out = {"exception": type(e).__name__}
    for key, getter in [("condition", "getCondition"), ("sqlstate", "getSqlState")]:
        try:
            out[key] = getattr(e, getter)()
        except Exception:
            out[key] = None
    msg = e.getMessage() if hasattr(e, "getMessage") else str(e)
    out["message"] = msg.split("\n")[0].strip()
    return out


def accuracy(e):
    if e == 0:
        return INT_MAX
    r = 1.0 / e
    return min(INT_MAX, math.ceil(r)) if math.isfinite(r) else INT_MAX


def run_case(s, case):
    out = {k: render(v) if k in ("probabilities", "relative_error") else v for k, v in case.items()}
    child = s.sql(case["input"])
    df = DataFrame(P.StatApproxQuantile(child._plan, case["cols"], case["probabilities"], case["relative_error"]), s)
    rel = {}
    try:
        table, _ = df._to_table()
        rel["arrow_schema"] = [{"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in table.schema]
        rel["row_count"] = table.num_rows
        rel["value"] = render(table[0][0].as_py())
    except Exception as e:
        rel["error"] = error(e)
    try:
        rel["analyzed_schema"] = df.schema.jsonValue()
    except Exception as e:
        rel["analyzed_schema_error"] = error(e)
    out["relation"] = rel

    client = {}
    try:
        client["value"] = render(child.approxQuantile(case["cols"], case["probabilities"], case["relative_error"]))
    except Exception as e:
        client["error"] = error(e)
    out["client"] = client

    e = case["relative_error"]
    probs = case["probabilities"]
    if "value" in rel and case["cols"] and math.isfinite(e):
        acc = accuracy(e)
        arr = (
            "array(" + ", ".join(f"double('{p!r}')" for p in probs) + ")" if probs else "CAST(array() AS array<double>)"
        )
        pa: dict[str, Any] = {"accuracy": acc, "all_rows": [], "nan_filtered": []}
        for c in case["cols"]:
            v = f"CAST({c} AS DOUBLE)"
            for key, where in [("all_rows", ""), ("nan_filtered", f" WHERE NOT isnan({v})")]:
                q = f"SELECT percentile_approx({v}, {arr}, {acc}) FROM ({case['input']}){where}"
                try:
                    pa[key].append(render(s.sql(q).collect()[0][0]))
                except Exception as ex:
                    pa[key].append({"error": error(ex)})
        # The accuracy a truncating 1 / relative_error would give, where it differs.
        trunc = int(1.0 / e) if e else INT_MAX
        if 0 < trunc <= INT_MAX and trunc != acc:
            pa["truncated_accuracy"] = trunc
            pa["truncated_nan_filtered"] = []
            for c in case["cols"]:
                v = f"CAST({c} AS DOUBLE)"
                q = f"SELECT percentile_approx({v}, {arr}, {trunc}) FROM ({case['input']}) WHERE NOT isnan({v})"
                pa["truncated_nan_filtered"].append(render(s.sql(q).collect()[0][0]))
        out["percentile_approx"] = pa
    return out


def main(path):
    log = open("/tmp/connect-server.log", "w")  # noqa: SIM115 (held for the server's lifetime)
    server = subprocess.Popen(
        [
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[1]",
            "--conf",
            "spark.sql.shuffle.partitions=1",
            "--conf",
            "spark.ui.enabled=false",
            "--class",
            "org.apache.spark.sql.connect.service.SparkConnectServer",
            "spark-internal",
        ],
        stdout=log,
        stderr=log,
        cwd="/tmp",
    )
    try:
        for _ in range(120):
            if server.poll() is not None:
                raise RuntimeError(f"the Connect server exited with {server.returncode}; see /tmp/connect-server.log")
            try:
                socket.create_connection(("127.0.0.1", 15002)).close()
                break
            except OSError:
                time.sleep(1)
        s = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
        doc = {
            "spark": s.version,
            "generator": "tests/scripts/gen_connect_approx_quantile_goldens.py",
            "cases": [run_case(s, c) for c in CASES],
        }
        s.conf.set("spark.sql.ansi.enabled", "false")
        doc["ansi_false"] = [
            run_case(s, c)
            for c in CASES
            if c["name"] in ("int", "long", "decimal", "nan", "all_null", "infinities", "non_numeric_string")
        ]
        s.stop()
    finally:
        server.terminate()
    with open(path, "w", encoding="utf-8") as f:
        f.write("{\n")
        f.write(f' "spark": {json.dumps(doc["spark"])},\n "generator": {json.dumps(doc["generator"])},\n')
        for i, key in enumerate(["cases", "ansi_false"]):
            f.write(f' "{key}": [\n')
            f.write(",\n".join("  " + json.dumps(c) for c in doc[key]))
            f.write("\n ]" + ("," if i == 0 else "") + "\n")
        f.write("}\n")


if __name__ == "__main__":
    main(sys.argv[1])

#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes tests/fixtures/spark-4.2.0/connect-freq-items.json: Spark 4.2.0's answers for Spark
Connect's `StatFreqItems` relation (relation 106, PySpark's `df.stat.freqItems`).

The script starts a Spark Connect server (`local[1]`, so every input is one partition and the
Karp-Schenker-Papadimitriou map sees the rows in input order) inside the pinned image and talks to
it with the real PySpark 4.2 Connect client. Every expected value is that server's answer:

- `relation`: the relation is sent as is (`support` left unset for `support: null`, which is the
  proto's `optional double support` being absent); the Arrow schema, the rows and the analyzed
  schema are recorded, or the error. Items are recorded in the order Spark returned them
  (`items`) and sorted by their rendering (`sorted_items`); the order is a Scala `mutable.HashMap`
  iteration order and is only pinned by the engine where `order_stable` says so (never: compare
  `sorted_items`).
- `client`: what `df.stat.freqItems(cols, support)` itself returns or raises (the Connect client
  always sends 0.01 for `support=None`).

Error messages are recorded up to their first line. Doubles are recorded as Python `repr` strings
("nan", "inf", "-0.0"), binary as hex, decimals as strings.

Run from the repository root, with the client's Python dependencies outside the image (the same
command as gen_connect_approx_quantile_goldens.py, with this script and
/out/connect-freq-items.json).
"""

import datetime
import decimal
import json
import math
import socket
import subprocess
import sys
import time

from pyspark.sql.connect import plan as P
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.session import SparkSession


def values(sql_type, items):
    rows = ", ".join(f"(CAST({v} AS {sql_type}))" for v in items)
    return f"SELECT * FROM VALUES {rows} AS t(c)"


def strs(items):
    return values("STRING", ["NULL" if v is None else "'" + v + "'" for v in items])


def ints(items):
    return values("INT", ["NULL" if v is None else v for v in items])


def doubles(items):
    return values("DOUBLE", ["NULL" if v is None else f"'{v}'" for v in items])


SEQ = "aabcabdaefaag"  # a=6 of 13
MAJ = strs(list(SEQ))
INT = ints([1, 2, 1, 3, 1, 4, 1, 5, 1, 1])
NULLS = strs(["a", None, "a", None, None, "b", "a"])
ALL_NULL = strs([None, None, None])
EMPTY = "SELECT CAST('x' AS STRING) AS c WHERE false"
R1000 = "SELECT CAST(CASE WHEN id % 5 < 3 THEN 7 ELSE id END AS BIGINT) AS c FROM range(1, 1001, 1, 1)"
R1000_4P = "SELECT CAST(CASE WHEN id % 5 < 3 THEN 7 ELSE id END AS BIGINT) AS c FROM range(1, 1001, 1, 4)"
# Karp map-size 2 (support 0.5): decrements and evictions in a hand-checkable order.
KARP2 = strs(list("abcabcaabbc"))
DOUBLES = doubles(["NaN", "NaN", "-0.0", "0.0", "-0.0", "Infinity", "-Infinity", "1.5", "NaN", "0.0"])
MULTI = """SELECT * FROM VALUES
  (1, 'x', CAST(NULL AS DOUBLE), 'p'), (1, 'y', NULL, 'p'), (2, 'x', NULL, 'q'),
  (1, 'x', NULL, 'p'), (3, NULL, NULL, 'p') AS t(a, s, n, u)"""
TYPED = """SELECT * FROM VALUES
  (CAST(1 AS TINYINT), CAST(2 AS SMALLINT), CAST(3 AS BIGINT), CAST(1.5 AS FLOAT), CAST(2.25 AS DECIMAL(10,2)),
   true, DATE'2020-01-01', TIMESTAMP'2020-01-01 00:00:00', X'0102', array(1, 2), named_struct('x', 1.5D, 'y', 'q'),
   map('k', 1), INTERVAL '1' YEAR, INTERVAL '1' DAY, 4.5D, 'v'),
  (CAST(1 AS TINYINT), CAST(2 AS SMALLINT), CAST(3 AS BIGINT), CAST(1.5 AS FLOAT), CAST(2.25 AS DECIMAL(10,2)),
   true, DATE'2020-01-01', TIMESTAMP'2020-01-01 00:00:00', X'0102', array(1, 2), named_struct('x', 1.5D, 'y', 'q'),
   map('k', 1), INTERVAL '1' YEAR, INTERVAL '1' DAY, 4.5D, 'v')
  AS t(ti, si, bi, f, dec, b, d, ts, bin, arr, st, mp, ym, dt, Mixed, `do.t`)"""
NESTED = """SELECT * FROM VALUES
  (array(1, CAST(NULL AS INT)), named_struct('x', 1.5D, 'n', CAST(NULL AS STRING))),
  (array(1, NULL), named_struct('x', 1.5D, 'n', NULL)),
  (array(2), named_struct('x', double('NaN'), 'n', 'z')) AS t(arr, st)"""
NONNULL_COL = "SELECT CAST(id AS INT) AS c FROM range(0, 5, 1, 1)"

CASES = []


def add(name, sql, cols, support, note=None):
    CASES.append({"name": name, "input": sql, "cols": cols, "support": support, "note": note})


add("default_support_absent", MAJ, ["c"], None, "support field unset on the wire (proto optional): Spark uses 0.01")
add("support_0.01", MAJ, ["c"], 0.01)
add("clear_majority_default", R1000, ["c"], 0.5, "7 is 60% of rows; support 0.5 keeps size 2")
add("clear_majority_support_0.3", R1000, ["c"], 0.3)
add("clear_majority_support_0.6", R1000, ["c"], 0.6, "size 1: only the Misra-Gries survivor")
add("clear_majority_support_0.9", R1000, ["c"], 0.9, "size 1")
add("clear_majority_support_1.0", R1000, ["c"], 1.0, "size 1")
add("multi_partition_4", R1000_4P, ["c"], 0.5, "four partitions: merge order is not pinned")
for s in [0.5, 0.34, 0.3, 0.25, 0.2, 0.1, 0.07, 1e-4, 0.0001000001, 1.0]:
    add(f"karp_support_{s!r}", KARP2, ["c"], s, f"map size int(1/support)={int(1 / s)}")
add("karp_seq_support_0.5", MAJ, ["c"], 0.5)
add("karp_seq_support_0.3", MAJ, ["c"], 0.3)
add("karp_seq_support_0.2", MAJ, ["c"], 0.2)
add("karp_seq_support_0.1", MAJ, ["c"], 0.1)
add("int", INT, ["c"], 0.3)
add("int_support_0.5", INT, ["c"], 0.5)
add("nulls", NULLS, ["c"], 0.3, "NULL is a key like any other (counted, may be returned)")
add("nulls_support_0.1", NULLS, ["c"], 0.1)
add("all_null", ALL_NULL, ["c"], 0.3)
add("empty_input", EMPTY, ["c"], 0.3, "global aggregate: one row, empty array, never NULL")
add("empty_input_default", EMPTY, ["c"], None)
add("doubles_nan_zero_inf", DOUBLES, ["c"], 0.1, "NaN == NaN and -0.0 vs 0.0 as map keys")
add("doubles_nan_zero_inf_support_0.3", DOUBLES, ["c"], 0.3)
add("nested_array_struct", NESTED, ["arr", "st"], 0.3, "null inside array/struct elements; NaN in a struct")
add("nested_array_struct_support_0.1", NESTED, ["arr", "st"], 0.1)
add("non_nullable_column", NONNULL_COL, ["c"], 0.3, "containsNull follows the input column nullability")
add("multi_columns", MULTI, ["a", "s", "n", "u"], 0.3, "each column independent; all-null column")
add("multi_columns_reordered", MULTI, ["u", "a"], 0.3)
add("duplicate_columns", MULTI, ["a", "a"], 0.3, "duplicate output names")
add("duplicate_columns_case", MULTI, ["a", "A"], 0.3, "output names keep the given case")
add("case_insensitive_column", TYPED, ["mixed"], 0.5, "output name is the given text")
add("dotted_column_quoted", TYPED, ["`do.t`"], 0.5)
add("dotted_column_unquoted", TYPED, ["do.t"], 0.5)
add("nested_field", TYPED, ["st.x"], 0.5)
add("star_column", MULTI, ["*"], 0.5)
add("unknown_column", MULTI, ["nope"], 0.3)
add("unknown_column_second", MULTI, ["a", "nope"], 0.3)
add("empty_columns", MULTI, [], 0.3, "no columns: a select of nothing")
add("empty_columns_default", MULTI, [], None)
add("empty_columns_bad_support", MULTI, [], 2.0)
for c, name in [
    ("ti", "tinyint"),
    ("si", "smallint"),
    ("bi", "bigint"),
    ("f", "float"),
    ("dec", "decimal"),
    ("b", "boolean"),
    ("d", "date"),
    ("ts", "timestamp"),
    ("bin", "binary"),
    ("arr", "array"),
    ("st", "struct"),
    ("mp", "map"),
    ("ym", "year_month_interval"),
    ("dt", "day_time_interval"),
]:
    add(f"type_{name}", TYPED, [c], 0.5)
add("type_void", "SELECT NULL AS v FROM range(3)", ["v"], 0.5)
for label, s in [
    ("0", 0.0),
    ("neg", -0.1),
    ("0.00009", 0.00009),
    ("1.0001", 1.0001),
    ("2", 2.0),
    ("nan", math.nan),
    ("inf", math.inf),
    ("neg_inf", -math.inf),
    ("1e-300", 1e-300),
]:
    add(f"support_invalid_{label}", MAJ, ["c"], s)
add("support_invalid_and_unknown_column", MAJ, ["nope"], 2.0, "which error comes first")
add("support_invalid_empty_input", EMPTY, ["c"], 2.0)
add("support_boundary_1e-4_large", "SELECT CAST(id % 3 AS INT) AS c FROM range(0, 30000, 1, 1)", ["c"], 1e-4)


def render(v):
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, bytes):
        return "0x" + v.hex()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, (datetime.date, datetime.datetime, datetime.timedelta)):
        return str(v)
    if isinstance(v, dict):
        return {str(k): render(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        if v and all(isinstance(x, tuple) and len(x) == 2 for x in v):
            return [[render(a), render(b)] for a, b in v]
        return [render(x) for x in v]
    if hasattr(v, "asDict"):
        return render(v.asDict())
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


class NoSupportFreqItems(P.StatFreqItems):
    """StatFreqItems with the optional `support` left unset."""

    def plan(self, session):
        plan = self._create_proto_relation()
        plan.freq_items.input.CopyFrom(self._child.plan(session))
        plan.freq_items.cols.extend(self._cols)
        return plan


def run_case(s, case):
    out = dict(case)
    out["support"] = None if case["support"] is None else repr(case["support"])
    child = s.sql(case["input"])
    cls = NoSupportFreqItems if case["support"] is None else P.StatFreqItems
    sup = case["support"] if case["support"] is not None else 0.0
    df = DataFrame(cls(child._plan, case["cols"], sup), s)
    rel = {}
    try:
        table, _ = df._to_table()
        rel["arrow_schema"] = [{"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in table.schema]
        rel["row_count"] = table.num_rows
        cols = []
        for i in range(table.num_columns):
            items = render(table[i][0].as_py()) if table.num_rows else None
            cols.append(
                {
                    "items": items,
                    "sorted_items": None if items is None else sorted(items, key=lambda x: json.dumps(x)),
                }
            )
        rel["columns"] = cols
    except Exception as e:
        rel["error"] = error(e)
    try:
        rel["analyzed_schema"] = df.schema.jsonValue()
    except Exception as e:
        rel["analyzed_schema_error"] = error(e)
    out["relation"] = rel
    client = {}
    try:
        res = child.stat.freqItems(case["cols"], case["support"]).collect()
        client["rows"] = [render(r.asDict()) if hasattr(r, "asDict") else render(r) for r in res]
    except Exception as e:
        client["error"] = error(e)
    out["client"] = client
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
            "generator": "tests/scripts/gen_connect_freq_items_goldens.py",
            "cases": [run_case(s, c) for c in CASES],
        }
        s.conf.set("spark.sql.ansi.enabled", "false")
        doc["ansi_false"] = [
            run_case(s, c)
            for c in CASES
            if c["name"]
            in ("default_support_absent", "nulls", "doubles_nan_zero_inf", "support_invalid_2", "type_date")
        ]
        s.conf.unset("spark.sql.ansi.enabled")
        s.conf.set("spark.sql.caseSensitive", "true")
        doc["case_sensitive"] = [
            run_case(s, c)
            for c in CASES
            if c["name"] in ("case_insensitive_column", "duplicate_columns_case", "multi_columns")
        ]
        s.stop()
    finally:
        server.terminate()
    with open(path, "w", encoding="utf-8") as f:
        f.write("{\n")
        f.write(f' "spark": {json.dumps(doc["spark"])},\n "generator": {json.dumps(doc["generator"])},\n')
        keys = ["cases", "ansi_false", "case_sensitive"]
        for i, key in enumerate(keys):
            f.write(f' "{key}": [\n')
            f.write(",\n".join("  " + json.dumps(c) for c in doc[key]))
            f.write("\n ]" + ("," if i < len(keys) - 1 else "") + "\n")
        f.write("}\n")


if __name__ == "__main__":
    main(sys.argv[1])

#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes tests/fixtures/spark-4.2.0/connect-complex-access.json: Spark 4.2.0's answers for the
Column calls that reach Spark Connect as `UnresolvedExtractValue` (`col[k]`, `getField`,
`getItem`) and `UpdateFields` (`withField`, `dropFields`).

The script starts a Spark Connect server inside the pinned image and talks to it with the real
PySpark 4.2 Connect client. Each case records the plan the client sends (`plan`, the
`spark.connect.Plan` bytes in hex), so a test replays exactly those bytes, and the server's answer: the schema
and the rows, or the error.

Run from the repository root as gen_connect_approx_quantile_goldens.py describes, with this script
and /out/connect-complex-access.json.
"""

import json
import socket
import subprocess
import sys
import time

from pyspark.sql.connect import functions as F
from pyspark.sql.connect.session import SparkSession

INPUT = """SELECT * FROM VALUES
  (array(10, 20), map('k', 1, 'j', 2), named_struct('a', 1, 'b', 'x', 'n', named_struct('c', 2, 'd', 3)),
   array(named_struct('a', 1), named_struct('a', 2)), 1, 'k'),
  (array(30), map('z', 3), CAST(NULL AS STRUCT<a: INT, b: STRING, n: STRUCT<c: INT, d: INT>>),
   CAST(NULL AS ARRAY<STRUCT<a: INT>>), 0, 'z')
  AS t(arr, mp, st, structs, i, k)"""

CASES = [
    ("array_index", lambda: F.col("arr")[0]),
    ("array_get_item", lambda: F.col("arr").getItem(0)),
    ("array_index_column", lambda: F.col("arr")[F.col("i")]),
    ("array_index_out_of_bounds", lambda: F.col("arr")[5]),
    ("array_index_negative", lambda: F.col("arr")[-1]),
    ("map_key", lambda: F.col("mp")["k"]),
    ("map_missing_key", lambda: F.col("mp")["nope"]),
    ("map_key_column", lambda: F.col("mp")[F.col("k")]),
    ("struct_get_field", lambda: F.col("st").getField("a")),
    ("struct_index", lambda: F.col("st")["b"]),
    ("struct_attribute", lambda: F.col("st").n.c),
    ("struct_field_case", lambda: F.col("st").getField("A")),
    ("struct_missing_field", lambda: F.col("st").getField("nope")),
    ("struct_index_not_string", lambda: F.col("st")[0]),
    ("array_of_structs_field", lambda: F.col("structs").getField("a")),
    ("extract_from_int", lambda: F.col("i").getField("a")),
    ("with_field_add", lambda: F.col("st").withField("z", F.lit(5))),
    ("with_field_replace", lambda: F.col("st").withField("a", F.lit("new"))),
    ("with_field_replace_case", lambda: F.col("st").withField("A", F.lit(9))),
    ("with_field_nested", lambda: F.col("st").withField("n.c", F.lit(7))),
    ("with_field_nested_missing", lambda: F.col("st").withField("q.c", F.lit(7))),
    ("with_field_backticks", lambda: F.col("st").withField("`x.y`", F.lit(7))),
    ("with_field_not_struct", lambda: F.col("i").withField("a", F.lit(1))),
    ("with_field_chained", lambda: F.col("st").withField("z", F.lit(1)).withField("y", F.lit(2))),
    ("with_field_repeated", lambda: F.col("st").withField("z", F.lit(1)).withField("z", F.lit(2))),
    ("with_field_repeated_case", lambda: F.col("st").withField("a", F.lit(1)).withField("A", F.lit(2))),
    ("with_field_repeated_parent", lambda: F.col("st").withField("n.c", F.lit(7)).withField("n.d", F.lit(8))),
    ("with_then_drop", lambda: F.col("st").withField("z", F.lit(1)).dropFields("a")),
    ("drop_all_then_with", lambda: F.col("st").dropFields("a", "b", "n").withField("z", F.lit(1))),
    ("drop_field", lambda: F.col("st").dropFields("b")),
    ("drop_fields", lambda: F.col("st").dropFields("a", "b")),
    ("drop_field_nested", lambda: F.col("st").dropFields("n.c")),
    ("drop_field_missing", lambda: F.col("st").dropFields("nope")),
    ("drop_all_fields", lambda: F.col("st").dropFields("a", "b", "n")),
    ("with_field_empty_name", lambda: F.col("st").withField("", F.lit(5))),
]

# Run again with `spark.sql.ansi.enabled=false`, where an array index out of range is NULL.
ANSI_OFF_CASES = [
    ("array_index_out_of_bounds_ansi_off", lambda: F.col("arr")[5]),
    ("array_index_negative_ansi_off", lambda: F.col("arr")[-1]),
]


def error(e):
    out = {}
    for key, getter in [("condition", "getCondition"), ("sqlstate", "getSqlState")]:
        try:
            out[key] = getattr(e, getter)()
        except Exception:
            out[key] = None
    out["message"] = (e.getMessage() if hasattr(e, "getMessage") else str(e)).split("\n")[0].strip().removesuffix(";")
    return out


def render(v):
    if hasattr(v, "asDict"):
        return {k: render(x) for k, x in v.asDict().items()}
    if isinstance(v, dict):
        return {str(k): render(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [render(x) for x in v]
    return v


def run_case(s, name, column):
    df = s.sql(INPUT).select(column())
    plan = df._plan.to_proto(s.client)
    out = {"name": name, "plan": plan.SerializeToString().hex()}
    try:
        rows = df.collect()
        out["schema"] = df.schema.jsonValue()
        out["rows"] = [[render(v) for v in r] for r in rows]
    except Exception as e:
        out["error"] = error(e)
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
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + 120
        while True:
            try:
                socket.create_connection(("127.0.0.1", 15002), timeout=1).close()
                break
            except OSError:
                if time.monotonic() > deadline or server.poll() is not None:
                    raise
                time.sleep(1)
        s = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
        out = {"spark": s.version, "input": INPUT, "cases": [run_case(s, n, c) for n, c in CASES]}
        s.conf.set("spark.sql.ansi.enabled", "false")
        out["cases"] += [{**run_case(s, n, c), "ansi": False} for n, c in ANSI_OFF_CASES]
        with open(path, "w") as f:
            json.dump(out, f, indent=1, sort_keys=True)
            f.write("\n")
        s.stop()
    finally:
        server.kill()


if __name__ == "__main__":
    main(sys.argv[1])

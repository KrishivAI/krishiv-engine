#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixture for the ANSI mode a view's query runs in (VIEW-ANSI).

Spark stores the session's settings with a view and runs the view's text under them, so an overflow in a view made
with ANSI off wraps for a reader with ANSI on. Each step below runs in a REAL Spark session under its own
`spark.sql.ansi.enabled`; the fixture records its rows (cells cast to string by Spark, sorted) or its error class.
A step with `frame` makes a temporary view from a DataFrame instead of running SQL.

Usage (from repo root; once per Spark version):

    mkdir -p /tmp/viewansi && chmod 777 /tmp/viewansi
    docker run --rm --cpus 2 --memory 4g -v "$PWD/tests/scripts:/s:ro" -v /tmp/viewansi:/w apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit --driver-memory 2g /s/gen_view_ansi_mode.py /w/view-ansi-mode.json
    cp /tmp/viewansi/view-ansi-mode.json tests/fixtures/spark-4.2.0/
"""

from __future__ import annotations

import json
import re
import sys
from typing import Any

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_view_ansi_mode.py"
BIG = "9" * 38

SETUP = [
    "create table t (g int, l bigint, i int, d decimal(38,0), x double) using parquet",
    "insert into t values "
    f"(1, 9223372036854775807, 2147483647, cast('{BIG}' as decimal(38,0)), 1), "
    f"(1, 1, 1, cast('{BIG}' as decimal(38,0)), 1), (2, 5, 2147483646, 1, 2)",
    "create table c (g int, x double, y double) using parquet",
    "insert into c values (1, 1, 1), (1, 1, 2), (2, 1, 1), (3, 1, 1), (3, 2, 3)",
]

# Views that read the same whatever the session's mode is: the text runs in the mode of its creator.
VIEWS = {
    "sum_long": "select g, sum(l) r from t group by g",
    "sum_decimal": "select g, sum(d) r from t group by g",
    "avg_decimal": "select g, avg(d) r from t group by g",
    "avg_long": "select g, avg(l) r from t group by g",
    "sum_distinct": "select sum(distinct l) r from t",
    "sum_filter": "select sum(l) filter (where g = 1) r from t",
    "sum_global": "select sum(l) r from t",
    "sum_of_expression": "select sum(i + 1) r from t",
    "try_sum": "select try_sum(l) r from t",
    "having": "select g from t group by g having sum(l) < 0",
    "rollup": "select g, sum(l) r from t where g = 1 group by rollup(g)",
    "scalar_subquery": "select (select sum(l) from t) r",
    "window_running": "select g, l, sum(l) over (partition by g order by l) r from t",
    "window_partition": "select g, sum(l) over (partition by g) r from t",
    "window_sliding": "select g, sum(l) over (partition by g order by l rows between 1 preceding and current row) r "
    "from t",
    "window_sum_decimal": "select g, sum(d) over (partition by g) r from t",
    "window_avg_decimal": "select g, avg(d) over (partition by g) r from t",
    "regr_avgx": "select regr_avgx(d, d) r from t where g = 1 and l = 1",
    "corr_no_variance": "select corr(x, y) r from c where g = 1",
    "corr_one_row": "select corr(x, y) r from c where g = 2",
    "corr": "select corr(x, y) r from c where g = 3",
    "corr_window": "select corr(x, y) over (partition by g) r from c where g = 1",
    "stddev": "select stddev(x) r, var_samp(x) v from c where g = 2",
    "cast": "select cast('abc' as int) r",
    "aggregate_argument": "select sum(cast('z' as bigint)) r from t",
    "aggregate_filter": "select sum(l) filter (where cast('z' as int) is null) r from t",
    # The exception: the bound of a RANGE frame is computed in the reader's mode.
    "range_frame": "select g, count(*) over (order by i range between current row and 5 following) r from t",
}

MODES = (True, False)


def name(mode: bool) -> str:
    """The part of a view's name that says which mode made it."""
    return "ansi" if mode else "legacy"


def steps() -> list[dict[str, Any]]:
    """Every step in order: a case, the mode it runs in, and its statement."""
    out: list[dict[str, Any]] = [{"case": "setup", "ansi": False, "sql": sql} for sql in SETUP]

    def add(case: str, ansi: bool, sql: str, frame: str | None = None) -> None:
        out.append({"case": case, "ansi": ansi, "sql": sql} | ({"frame": frame} if frame else {}))

    def read(case: str, view: str) -> None:
        for reader in MODES:
            add(case, reader, f"select * from {view}")

    for case, body in VIEWS.items():
        for maker in MODES:
            view = f"v_{case}_{name(maker)}"
            add(case, maker, f"create view {view} as {body}")
            read(case, view)
    for case in ("sum_long", "avg_decimal", "cast", "window_partition"):
        for maker in MODES:
            view = f"tmp_{case}_{name(maker)}"
            add("temporary_view", maker, f"create temporary view {view} as {VIEWS[case]}")
            read("temporary_view", view)
            view = f"df_{case}_{name(maker)}"
            add("frame_view", maker, VIEWS[case], view)
            read("frame_view", view)
    # A view over a view: each text runs in its own mode, the reader's own aggregates in the reader's.
    add("nested", False, "create view v_rows as select g, l from t")
    for inner in MODES:
        for outer in MODES:
            view = f"n_{name(outer)}_{name(inner)}"
            add("nested", outer, f"create view {view} as select r from v_sum_global_{name(inner)}")
            read("nested", view)
            view = f"o_{name(outer)}_{name(inner)}"
            add(
                "nested",
                outer,
                f"create view {view} as select sum(l) r, (select max(r) from "
                f"v_sum_global_{name(inner)}) m from t where g = 2",
            )
            read("nested", view)
        for reader in MODES:
            add("nested", reader, "select sum(l) r from v_rows")
            add("nested", reader, f"select (select r from v_sum_global_{name(inner)}) v, sum(l) r from t")
    # What stores the session's mode again, and what keeps the view's.
    body = VIEWS["sum_global"]
    changes = {
        "alter_as": f"alter view {{}} as {body}",
        "replace": f"create or replace view {{}} as {body}",
        "properties": "alter view {} set tblproperties ('k' = 'v')",
        "rename": "alter view {} rename to {}_renamed",
        "schema_evolution": "alter view {} with schema evolution",
        "schema_compensation": "alter view {} with schema compensation",
    }
    for change, sql in changes.items():
        for maker in MODES:
            view = f"d_{change}_{name(maker)}"
            add(change, maker, f"create view {view} as {body}")
            add(change, not maker, sql.replace("{}", view))
            read(change, view + ("_renamed" if change == "rename" else ""))
    return out


def error_class(text: str) -> str | None:
    """The class of an error, which PySpark 3.5 only shows in the Java exception's text."""
    found = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)?)\]", text)
    return found.group(1) if found else None


def main() -> None:
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp/warehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    recorded = steps()
    for step in recorded:
        spark.conf.set("spark.sql.ansi.enabled", str(step["ansi"]).lower())
        try:
            frame = spark.sql(step["sql"])
            if "frame" in step:
                frame.createOrReplaceTempView(step["frame"])
            elif frame.columns:
                cells = [f"coalesce(cast(`{c}` as string), 'NULL')" for c in frame.columns]
                rows = frame.selectExpr(f"concat_ws('|', {', '.join(cells)}) as line").collect()
                step["rows"] = sorted(row[0] for row in rows)
        except Exception as error:  # every failure is a result to record
            text = str(error)
            step["error"] = error_class(text) or ("PARSE_SYNTAX_ERROR" if "PARSE_SYNTAX_ERROR" in text else text[:200])
    document = {
        "format_version": FORMAT_VERSION,
        "spark_version": spark.version,
        "generator": GENERATOR,
        "steps": recorded,
    }
    with open(sys.argv[1], "w", encoding="utf-8") as out:
        json.dump(document, out, indent=1)
        out.write("\n")


if __name__ == "__main__":
    main()

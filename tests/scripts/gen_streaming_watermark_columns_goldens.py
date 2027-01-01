# SPDX-License-Identifier: Apache-2.0
"""Capture which columns carry a watermark, and what `withWatermark` refuses, from a real Spark run (0.4 row S1).

Output: tests/spark-golden/streaming/watermark/columns-<ver>.json. Every value in it is observed from the run.

Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_watermark_columns_goldens.py --version 4.2.0

Spark marks a column by the metadata key `spark.watermarkDelayMs`, which `DataFrame.schema` shows. Each case builds
one DataFrame (no query starts) and records the marked columns with their delay in milliseconds, or the error. The
`filters` cases record the order of the filters and the watermark in the optimized plan.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import tempfile

from gen_streaming_watermark_goldens import error_of

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "streaming" / "watermark"
SCHEMA = "k STRING, ts TIMESTAMP, other TIMESTAMP, ntz TIMESTAMP_NTZ, day DATE, n BIGINT, s STRUCT<ts: TIMESTAMP>"
KEY = "spark.watermarkDelayMs"


def cases(F, s, b):
    """Name -> a function that builds the DataFrame. `s` is the stream, `b` the same columns as a batch."""
    wm = lambda c="ts", d="10 seconds": s.withWatermark(c, d)  # noqa: E731
    return {
        "plain": lambda: wm(),
        "name_in_other_case": lambda: wm("TS"),
        "one_month": lambda: wm(d="1 month"),
        "month_day_time": lambda: wm(d="1 month 2 days 3 seconds"),
        "below_a_millisecond": lambda: wm(d="1999 microseconds"),
        "negative_month_positive_sum": lambda: wm(d="-1 month 40 days"),
        "minus_one_microsecond": lambda: wm(d="-1 microsecond"),
        "ntz": lambda: wm("ntz"),
        "date": lambda: wm("day"),
        "bigint": lambda: wm("n"),
        "struct": lambda: wm("s"),
        "nested_field": lambda: wm("s.ts"),
        "unknown_column": lambda: wm("nope"),
        "backquoted": lambda: wm("`ts`"),
        "ambiguous": lambda: s.select("ts", F.col("other").alias("ts")).withWatermark("ts", "1 second"),
        "window_column": lambda: s.select(F.window("ts", "5 seconds")).withWatermark("window", "1 second"),
        "second_column_replaces": lambda: wm().withWatermark("other", "5 seconds"),
        "same_column_again": lambda: wm().withWatermark("ts", "5 seconds"),
        "select": lambda: wm().select("ts", "k"),
        "select_alias": lambda: wm().select(F.col("ts").alias("t2")),
        "select_twice": lambda: wm().select("ts", F.col("ts").alias("t2")),
        "select_cast_same_type": lambda: wm().select(F.col("ts").cast("timestamp").alias("t2")),
        "select_cast_string": lambda: wm().select(F.col("ts").cast("string").alias("t2")),
        "select_plus_interval": lambda: wm().select(F.expr("ts + interval 1 second").alias("t2")),
        "select_coalesce": lambda: wm().select(F.coalesce("ts", "other").alias("t2")),
        "select_in_struct": lambda: wm().select(F.struct("ts").alias("st")),
        "select_field_of_struct": lambda: wm().select(F.struct("ts").alias("st")).select(F.col("st.ts").alias("t2")),
        "with_column_renamed": lambda: wm().withColumnRenamed("ts", "t2"),
        "with_column_other": lambda: wm().withColumn("x", F.lit(1)),
        "with_column_replaces": lambda: wm().withColumn("ts", F.col("other")),
        "to_df": lambda: wm().select("k", "ts").toDF("a", "b"),
        "alias_df": lambda: wm().alias("q").select("q.ts"),
        "drop": lambda: wm().drop("ts"),
        "filter": lambda: wm().filter("k = 'a'"),
        "fillna": lambda: wm().fillna({"k": "x"}),
        "window": lambda: wm().select(F.window("ts", "5 seconds")),
        "window_alias": lambda: wm().select(F.window("ts", "5 seconds").alias("w")),
        "window_fields": lambda: wm().select(F.window("ts", "5 seconds").alias("w")).select("w.start", "w.end"),
        "window_sliding": lambda: wm().select(F.window("ts", "10 seconds", "5 seconds")),
        "window_of_unmarked": lambda: wm().select(F.window("other", "5 seconds")),
        "window_of_expression": lambda: wm().select(F.window(F.expr("ts + interval 1 second"), "5 seconds")),
        "window_group": lambda: wm().groupBy(F.window("ts", "5 seconds"), "k").count(),
        "window_group_alias": lambda: wm().groupBy(F.window("ts", "5 seconds").alias("w")).count(),
        "ts_group": lambda: wm().groupBy("ts").count(),
        "ts_group_alias": lambda: wm().groupBy(F.col("ts").alias("t2")).count(),
        "max_ts": lambda: wm().groupBy("k").agg(F.max("ts").alias("m")),
        "first_ts": lambda: wm().groupBy("k").agg(F.first("ts").alias("m")),
        "session_window_group": lambda: wm().groupBy(F.session_window("ts", "5 seconds"), "k").count(),
        "window_time": lambda: wm().groupBy(F.window("ts", "5 seconds")).count().select(F.window_time("window")),
        "window_of_window": lambda: (
            wm().groupBy(F.window("ts", "5 seconds")).count().groupBy(F.window("window", "10 seconds")).count()
        ),
        "distinct": lambda: wm().select("ts").distinct(),
        "drop_duplicates_other": lambda: wm().dropDuplicates(["k"]),
        "union_both": lambda: wm().select("ts").union(wm().select("ts")),
        "union_first_only": lambda: wm().select("ts").union(s.select("ts")),
        "union_second_only": lambda: s.select("ts").union(wm().select("ts")),
        "union_two_delays": lambda: wm().select("ts").union(wm(d="5 seconds").select("ts")),
        "union_by_name": lambda: wm().select("k", "ts").unionByName(wm().select("ts", "k")),
        "union_second_other_column": lambda: wm().select("ts", "other").union(wm().select("other", "ts")),
        "join_both": lambda: (
            wm()
            .alias("a")
            .join(s.withWatermark("other", "3 seconds").alias("b"), F.expr("a.k = b.k"))
            .select("a.ts", F.col("a.other").alias("ao"), F.col("b.ts").alias("bt"), F.col("b.other").alias("bo"))
        ),
        "join_batch": lambda: wm().join(b.select("k", F.col("other").alias("bo")), "k").select("ts", "bo"),
        "join_using_ts": lambda: wm().select("ts").join(wm().select("ts"), "ts"),
        "join_using_ts_right_marked": lambda: s.select("ts").join(wm().select("ts"), "ts"),
        "full_join_using_ts": lambda: wm().select("ts").join(wm().select("ts"), "ts", "full"),
        "self_join": lambda: (
            wm().alias("a").join(wm().alias("b"), F.expr("a.k = b.k")).select("a.ts", F.col("b.ts").alias("bt"))
        ),
        "explode": lambda: wm().select("ts", F.explode(F.array("n")).alias("x")),
        "explode_of_ts": lambda: wm().select(F.explode(F.array("ts")).alias("x")),
        "above_aggregate": lambda: (
            wm().groupBy(F.window("ts", "5 seconds")).count().withWatermark("window", "2 seconds")
        ),
        "limit": lambda: wm().limit(3),
        "batch": lambda: b.withWatermark("ts", "10 seconds"),
        "batch_string": lambda: b.withWatermark("k", "10 seconds"),
        "batch_unknown_column": lambda: b.withWatermark("nope", "10 seconds"),
        "batch_bad_delay": lambda: b.withWatermark("ts", "abc"),
        "batch_negative_delay": lambda: b.withWatermark("ts", "-1 seconds"),
        "bad_delay_and_unknown_column": lambda: wm("nope", "abc"),
        "negative_delay_and_unknown_column": lambda: wm("nope", "-1 seconds"),
        "empty_delay": lambda: wm(d=""),
        "number_delay": lambda: wm(d="10"),
        "error_below": lambda: s.select("nope").withWatermark("ts", "1 second"),
        "temp_view": lambda: view(wm()),
    }


def view(df):
    df.createOrReplaceTempView("wmv")
    return df.sparkSession.sql(
        "WITH c AS (SELECT ts AS t, k FROM wmv) SELECT x.t, y.t AS u FROM c x JOIN c y ON x.k = y.k"
    )


def filters(F, s):
    wm = s.withWatermark("ts", "10 seconds")
    return {
        "other_column": wm.filter("n > 5"),
        "event_time": wm.filter("ts > TIMESTAMP '2026-01-01 00:00:00'"),
        "both": wm.filter("n > 5 AND ts > TIMESTAMP '2026-01-01 00:00:00'"),
        "nondeterministic": wm.filter("rand(1) > 0.5"),
        "projected_alias": wm.select(F.col("n").alias("m"), "ts").filter("m > 5"),
        "unused_event_time": wm.select("n"),
        "limit": wm.limit(3),
        "below": s.filter("n > 5").withWatermark("ts", "10 seconds"),
    }


def marks_of(df) -> dict:
    return {"kind": "ok", "columns": [[f.name, (f.metadata or {}).get(KEY)] for f in df.schema.fields]}


def order_of(df) -> list[str]:
    """The operators of the optimized plan, top first, with the filters' conditions (column ids removed)."""
    import re

    # `optimizedPlan()` refuses a streaming plan that no query runs, so the optimizer is called on the analyzed plan.
    optimizer = df.sparkSession._jsparkSession.sessionState().optimizer()
    text = optimizer.execute(df._jdf.queryExecution().analyzed()).toString()
    out = []
    for line in text.splitlines():
        line = re.sub(r"#\d+L?", "", line).lstrip(" +-:")
        head = line.split(" ", 1)[0]
        out.append(line if head in ("Filter", "EventTimeWatermark") else head)
    return [re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}, ", "", x) for x in out]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    args = ap.parse_args()
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    assert spark.version == args.version, spark.version
    got, order = {}, {}
    with tempfile.TemporaryDirectory() as d:
        s = spark.readStream.schema(SCHEMA).json(d)
        b = spark.read.schema(SCHEMA).json(d)
        for name, make in cases(F, s, b).items():
            try:
                got[name] = marks_of(make())
            except Exception as e:
                got[name] = error_of(e)
        for name, df in filters(F, s).items():
            order[name] = order_of(df)
    spark.stop()
    doc = {
        "format_version": 1,
        "spark_version": args.version,
        "status": "oracle",
        "generator": "tests/scripts/gen_streaming_watermark_columns_goldens.py",
        "schema": SCHEMA,
        "cases": got,
        "filters": order,
    }
    out = OUT_DIR / f"columns-{args.version}.json"
    out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    print(f"wrote {out}: {len(got)} cases")


if __name__ == "__main__":
    main()

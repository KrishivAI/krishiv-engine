#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate Spark goldens for the streaming aggregation operator (S12, P4-T030).

Runs a REAL Spark (never from memory). Every case feeds one JSON file per step into a file-source stream, waits
until the query is idle (including the no-data batches Spark schedules when the watermark moves), and records, per
micro-batch, the rows handed to `foreachBatch` (the sink view of the output mode) plus the `stateOperators` and
`eventTime` fields of that batch's progress. `schema` holds the result columns of a case in order, as
[name, type, nullable]. Output order inside a batch is Spark's state-store iteration order
(`shuffle.partitions=1`); consumers must compare as multisets unless a case says otherwise. Nothing here is
transcribed from the Scala source: every value is captured from the run.

Sections of the fixture (keys of the JSON object):
  tumbling_*, plain_*, global_*, sliding_*, session_*, null_*   one micro-batch stream per case (steps -> batches)
  expansion_*                                                    batch (static) window expansion order
  agg_fn_*                                                       which aggregate functions a streaming query accepts
  multi_agg_*                                                    two aggregations in one query
  state_format_*                                                 spark.sql.streaming.aggregation.stateFormatVersion
  restart_*                                                      restart with a changed window / aggregate

Usage (from repo root; spark-submit mixes Python warnings into stdout, so the fixture is written to S12_OUT):

    docker run --rm -e S12_OUT=/out/aggregation.json -v "$PWD/tests/scripts:/work:ro" \
        -v "$PWD/tests/fixtures/spark-4.2.0/stream-aggregation:/out" apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit --master 'local[2]' /work/gen_stream_aggregation_goldens.py

Set `S12_ONLY=<prefix>[,<prefix>]` to run only the cases whose name starts with a prefix (debugging).
"""

import contextlib
import json
import os
import re
import shutil
import sys
import tempfile
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SRC_SCHEMA = "k string, t long, g string, v int"
# Timing-dependent progress fields are dropped from the fixture; their NAMES are recorded once in `_meta`.
VOLATILE = {"allUpdatesTimeMs", "allRemovalsTimeMs", "commitTimeMs", "memoryUsedBytes"}


def row(k="a", t=0, v=1, g=None):
    return {"k": k, "t": t, "v": v, "g": g}


def ts_df(df):
    return df.withColumn("ts", F.timestamp_seconds("t"))


def win_fmt(df, cols):
    """Render the window struct as epoch seconds so the fixture is timezone independent."""
    return df.select(
        F.col("window.start").cast("long").alias("ws"),
        F.col("window.end").cast("long").alias("we"),
        *cols,
    )


def sess_fmt(df, cols):
    return df.select(
        "k",
        F.col("session_window.start").cast("long").alias("ss"),
        F.col("session_window.end").cast("long").alias("se"),
        *cols,
    )


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def scrub(text):
    """Remove run-specific noise (ids, temp paths, expression ids, the plan dump) so the fixture is stable."""
    text = str(text)
    for marker in ("\n=== Streaming Query ===", ";\n~", ";\n'", ";\nAggregate", ";\nProject"):
        if marker in text:
            text = text.split(marker)[0]
    text = _UUID.sub("<uuid>", text)
    text = re.sub(r"/tmp/tmp\w+", "<tmp>", text)
    return re.sub(r"#\d+L?", "#N", text)[:900]


def chain(exc):
    """Every SparkThrowable in the JVM cause chain, outermost first."""
    out = []
    j = getattr(exc, "_origin", None)
    seen = 0
    while j is not None and seen < 16:
        seen += 1
        entry = {"java_class": j.getClass().getName()}
        try:
            cond = j.getCondition()
        except Exception:
            cond = None
        if cond is not None:
            entry["error_class"] = cond
            with contextlib.suppress(Exception):
                entry["sqlstate"] = j.getSqlState()
            try:
                params = j.getMessageParameters()
                entry["params"] = {k: scrub(params.get(k)) for k in sorted(params.keySet().toArray())}
            except Exception:
                pass
        with contextlib.suppress(Exception):
            entry["message"] = scrub(j.getMessage())
        out.append(entry)
        j = j.getCause()
    res = [e for e in out if "error_class" in e] or out[:1]
    if not res:
        res = [{"python_class": type(exc).__name__, "message": scrub(exc)}]
    return res


# ------------------------------------------------------------------------------------------------ stream runner
def start_query(spark, build, mode, src, ckpt, sink):
    df = ts_df(spark.readStream.schema(SRC_SCHEMA).option("maxFilesPerTrigger", 1).json(src))
    out = build(df)
    return out.writeStream.outputMode(mode).option("checkpointLocation", ckpt).foreachBatch(sink).start()


def settle(q, captured):
    """Wait until the query has run every batch it will run (data and no-data batches)."""
    stable = 0
    last = -1
    while stable < 3:
        q.processAllAvailable()
        time.sleep(0.7)
        n = len(captured)
        stable = stable + 1 if n == last else 0
        last = n


def schema_of(df):
    """The result columns in order: name, type as Spark writes it, nullable."""
    return [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]


def strip_progress(p):
    ops = []
    for s in p.get("stateOperators", []):
        ops.append({k: v for k, v in s.items() if k not in VOLATILE and k != "customMetrics"})
    ev = p.get("eventTime") or {}
    return (
        {
            "numInputRows": p.get("numInputRows"),
            "watermark": ev.get("watermark"),
            "stateOperators": ops,
        },
        sorted({k for s in p.get("stateOperators", []) for k in s}),
        sorted({k for s in p.get("stateOperators", []) for k in (s.get("customMetrics") or {})}),
    )


META = {"stateOperators_keys": set(), "stateOperators_customMetrics_keys": set()}


def run_stream(spark, build, mode, steps, conf=None):
    tmp = tempfile.mkdtemp()
    conf = conf or {}
    for k, v in conf.items():
        spark.conf.set(k, v)
    try:
        src, ckpt = os.path.join(tmp, "src"), os.path.join(tmp, "ckpt")
        os.makedirs(src)
        captured, schemas = [], []

        def sink(b, bid):
            schemas.append(schema_of(b))
            captured.append({"batchId": bid, "rows": [r.asDict(recursive=True) for r in b.collect()]})

        try:
            q = start_query(spark, build, mode, src, ckpt, sink)
        except Exception as e:
            return {"mode": mode, "start_error": chain(e)}
        out_steps = []
        try:
            for i, rows in enumerate(steps):
                n0 = len(captured)
                if rows is not None:
                    with open(os.path.join(src, f"part-{i}.json"), "w") as f:
                        for r in rows:
                            f.write(json.dumps(r) + "\n")
                try:
                    settle(q, captured)
                except Exception as e:
                    out_steps.append({"input": rows, "batches": captured[n0:], "query_error": chain(e)})
                    break
                out_steps.append({"input": rows, "batches": captured[n0:]})
            time.sleep(0.5)
            prog = {p["batchId"]: p for p in q.recentProgress}
            for s in out_steps:
                for b in s["batches"]:
                    p = prog.get(b["batchId"])
                    if p is None:
                        b["progress"] = None
                        continue
                    sp, k1, k2 = strip_progress(p)
                    b["progress"] = sp
                    META["stateOperators_keys"].update(k1)
                    META["stateOperators_customMetrics_keys"].update(k2)
        finally:
            with contextlib.suppress(Exception):
                q.stop()
        return {"mode": mode, "conf": conf, "schema": schemas[0] if schemas else None, "steps": out_steps}
    finally:
        for k in conf:
            spark.conf.unset(k)
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------------------------------------------------------ builders
def wm(df, delay="5 seconds"):
    return df.withWatermark("ts", delay)


def b_tumble(delay="5 seconds", dur="10 seconds"):
    return lambda df: win_fmt(
        wm(df, delay).groupBy(F.window("ts", dur)).agg(F.count("*").alias("c"), F.sum("v").alias("s")),
        ["c", "s"],
    )


def b_tumble_nowm(dur="10 seconds"):
    return lambda df: win_fmt(
        df.groupBy(F.window("ts", dur)).agg(F.count("*").alias("c"), F.sum("v").alias("s")), ["c", "s"]
    )


def b_slide(dur, slide, delay=None):
    def f(df):
        d = wm(df, delay) if delay else df
        return win_fmt(
            d.groupBy(F.window("ts", dur, slide)).agg(F.count("*").alias("c"), F.sum("v").alias("s")),
            ["c", "s"],
        )

    return f


def b_plain(df):
    return df.groupBy("k").agg(F.count("*").alias("c"), F.sum("v").alias("s"))


def b_global(df):
    return df.agg(F.count("*").alias("c"), F.sum("v").alias("s"))


def b_session(gap, delay="1 second"):
    def f(df):
        d = wm(df, delay) if delay else df
        return sess_fmt(
            d.groupBy("k", F.session_window("ts", gap)).agg(F.count("*").alias("c"), F.sum("v").alias("s")),
            ["c", "s"],
        )

    return f


# Tumbling steps: window 10s, watermark delay 5s. t = event time in epoch seconds.
TUMBLE_STEPS = [
    [row(t=1), row(t=3), row(t=12)],  # wm after: 12-5=7
    [row(t=8), row(t=5), row(t=15), row(t=25)],  # t=5 < wm 7 but window [0,10) still open; wm after: 20
    [row(t=2), row(t=14), row(t=21)],  # t=2 and t=14: windows [0,10),[10,20) end <= wm 20 (closed)
    [row(t=40)],  # wm after: 35; [20,30) closes in the no-data batch
    None,  # nothing new: does Spark run anything?
]
PLAIN_STEPS = [
    [row("a", 1, 5), row("b", 2, 7), row("a", 3, 2)],
    [row("b", 4, 1)],
    None,
    [row("c", 5, 9)],
]
# An empty file runs a batch, and a batch without rows emits the row again in update mode.
GLOBAL_STEPS = [[], [row(v=4), row(v=6)], None, [], [row(v=1)], []]
SLIDE_STEPS = [
    [row(t=1), row(t=3), row(t=12)],
    [row(t=8), row(t=5), row(t=15), row(t=25)],
    [row(t=2), row(t=14), row(t=21)],
    [row(t=40)],
    None,
]
# Complete mode, watermark delay 1s. A batch drops what was late for the watermark of the batch before it.
SESSION_LATE_STEPS = [
    [row("a", 1), row("b", 3)],
    [row("a", 30)],  # wm after: 29
    [row("a", 60)],  # wm after: 59
    # late at 29: a@2 (beside the kept session [1, 6)), b@24 (ends at 29) and c@5; b@25 and a@31 are not
    [row("a", 2), row("b", 24), row("c", 5), row("b", 25), row("a", 31)],
]
# Sessions that end before 1970, at 1970 and after. A watermark starts at 0, so it drops the first two kinds from the
# first batch on; a query without a watermark has no late rows.
SESSION_EPOCH_STEPS = [
    [row("a", -20), row("b", -5), row("a", 3)],
    [row("a", -18), row("c", -30), row("b", -4)],
]
# Session gap 5s on key a / b, watermark delay 1s.
SESSION_STEPS = [
    [row("a", 1, 1), row("a", 4, 2), row("b", 2, 4)],  # a:[1,9) b:[2,7); wm after = 4-1 = 3
    [row("a", 8, 8)],  # extends a to [1,13); wm after = 7
    [row("a", 30, 16), row("b", 10, 32), row("a", 2, 64)],  # a@2 may be late; wm after 29
    None,
    [row("a", 60, 1)],
    None,
]
DYN_GAP_STEPS = [
    [row("a", 1, g="5 seconds"), row("a", 4, g="5 seconds"), row("b", 2, g="10 seconds")],
    [row("a", 20, g="0 seconds"), row("a", 21, g="-3 seconds"), row("a", 22, g=None), row("b", 8, g="10 seconds")],
    [row("a", 40, g="5 seconds")],
    None,
]
NULL_TIME_STEPS = [
    [row("a", 1), row("a", None), row("b", 3)],
    [row("a", None)],
    [row("a", 30)],
    [row("a", 60)],
    None,
]
NULL_KEY_STEPS = [
    [row(None, 1, 5), row(None, 2, None), row("a", 3, 1)],
    [row(None, 4, 7)],
    [row("a", 5, None)],
]


def stream_cases():
    c = {}
    for mode in ("append", "update", "complete"):
        c[f"tumbling_{mode}"] = (b_tumble(), mode, TUMBLE_STEPS, None)
    c["tumbling_update_nowm"] = (b_tumble_nowm(), "update", TUMBLE_STEPS, None)
    c["tumbling_complete_nowm"] = (b_tumble_nowm(), "complete", TUMBLE_STEPS, None)
    c["tumbling_append_nowm_refused"] = (b_tumble_nowm(), "append", TUMBLE_STEPS[:1], None)
    for mode in ("update", "complete"):
        c[f"plain_{mode}"] = (b_plain, mode, PLAIN_STEPS, None)
        c[f"global_{mode}"] = (b_global, mode, GLOBAL_STEPS, None)
    c["plain_append_refused"] = (b_plain, "append", PLAIN_STEPS[:1], None)
    for mode in ("append", "update"):
        c[f"sliding_10s_5s_{mode}"] = (b_slide("10 seconds", "5 seconds", "5 seconds"), mode, SLIDE_STEPS, None)
    c["sliding_10s_5s_complete_nowm"] = (b_slide("10 seconds", "5 seconds"), "complete", SLIDE_STEPS[:3], None)
    c["sliding_10s_4s_update_nowm"] = (b_slide("10 seconds", "4 seconds"), "update", [SLIDE_STEPS[0]], None)
    c["sliding_10s_5s_update_negative_times"] = (
        b_slide("10 seconds", "5 seconds"),
        "update",
        [[row(t=-1), row(t=-7), row(t=-12), row(t=-5), row(t=0), row(t=5)]],
        None,
    )
    c["tumbling_update_negative_times"] = (
        b_tumble_nowm(),
        "update",
        [[row(t=-1), row(t=-10), row(t=-11), row(t=0), row(t=9)]],
        None,
    )
    for mode in ("append", "complete", "update"):
        c[f"session_{mode}"] = (b_session("5 seconds"), mode, SESSION_STEPS, None)
    c["session_complete_late"] = (b_session("5 seconds"), "complete", SESSION_LATE_STEPS, None)
    c["session_complete_before_1970"] = (b_session("5 seconds", None), "complete", SESSION_EPOCH_STEPS, None)
    c["session_complete_before_1970_watermark"] = (b_session("5 seconds"), "complete", SESSION_EPOCH_STEPS, None)
    c["session_append_dynamic_gap_expr"] = (
        lambda df: sess_fmt(
            wm(df, "1 second")
            .groupBy(
                "k",
                F.session_window("ts", F.when(F.col("k") == "a", F.lit("5 seconds")).otherwise(F.lit("10 seconds"))),
            )
            .agg(F.count("*").alias("c"), F.sum("v").alias("s")),
            ["c", "s"],
        ),
        "append",
        SESSION_STEPS,
        None,
    )
    c["session_append_gap_column"] = (
        lambda df: sess_fmt(
            wm(df, "1 second")
            .groupBy("k", F.session_window("ts", F.col("g")))
            .agg(F.count("*").alias("c"), F.sum("v").alias("s")),
            ["c", "s"],
        ),
        "append",
        DYN_GAP_STEPS,
        None,
    )
    c["session_complete_gap_column"] = (
        lambda df: sess_fmt(
            df.groupBy("k", F.session_window("ts", F.col("g"))).agg(F.count("*").alias("c"), F.sum("v").alias("s")),
            ["c", "s"],
        ),
        "complete",
        DYN_GAP_STEPS,
        None,
    )
    c["session_complete_zero_gap_literal"] = (
        lambda df: sess_fmt(df.groupBy("k", F.session_window("ts", "0 seconds")).agg(F.count("*").alias("c")), []),
        "complete",
        [[row("a", 1)]],
        None,
    )
    c["session_complete_negative_gap_literal"] = (
        lambda df: sess_fmt(df.groupBy("k", F.session_window("ts", "-5 seconds")).agg(F.count("*").alias("c")), []),
        "complete",
        [[row("a", 1)]],
        None,
    )
    c["session_without_key_refused"] = (
        lambda df: df.groupBy(F.session_window("ts", "5 seconds")).agg(F.count("*").alias("c")),
        "complete",
        [[row("a", 1)]],
        None,
    )
    c["null_time_tumbling_append"] = (b_tumble(), "append", NULL_TIME_STEPS, None)
    c["null_time_tumbling_update"] = (b_tumble_nowm(), "update", NULL_TIME_STEPS, None)
    c["null_time_session_complete"] = (
        lambda df: sess_fmt(df.groupBy("k", F.session_window("ts", "5 seconds")).agg(F.count("*").alias("c")), ["c"]),
        "complete",
        NULL_TIME_STEPS,
        None,
    )
    c["null_key_plain_update"] = (b_plain, "update", NULL_KEY_STEPS, None)
    c["null_key_plain_complete"] = (b_plain, "complete", NULL_KEY_STEPS, None)
    c["null_key_tumbling_update"] = (
        lambda df: win_fmt(
            df.groupBy(F.window("ts", "10 seconds"), "k").agg(F.count("*").alias("c")).select("window", "k", "c"),
            ["k", "c"],
        ),
        "update",
        NULL_KEY_STEPS,
        None,
    )
    # Multiple aggregations in one query
    c["multi_agg_windowed_chain_append"] = (
        lambda df: (
            wm(df)
            .groupBy(F.window("ts", "10 seconds"))
            .agg(F.count("*").alias("c"))
            .groupBy(F.window(F.window_time("window"), "20 seconds"))
            .agg(F.sum("c").alias("total"))
            .select(
                F.col("window.start").cast("long").alias("ws"), F.col("window.end").cast("long").alias("we"), "total"
            )
        ),
        "append",
        TUMBLE_STEPS,
        None,
    )
    legacy = {"spark.sql.streaming.statefulOperator.allowMultiple": "false"}
    c["multi_agg_windowed_chain_append_allowMultiple_false"] = (
        c["multi_agg_windowed_chain_append"][0],
        "append",
        TUMBLE_STEPS,
        legacy,
    )
    for mode in ("append", "update"):
        c[f"tumbling_{mode}_allowMultiple_false"] = (b_tumble(), mode, TUMBLE_STEPS, legacy)
    nodata = {"spark.sql.streaming.noDataMicroBatches.enabled": "false"}
    for mode in ("append", "update"):
        c[f"tumbling_{mode}_noDataBatches_disabled"] = (b_tumble(), mode, TUMBLE_STEPS, nodata)
    c["session_append_noDataBatches_disabled"] = (b_session("5 seconds"), "append", SESSION_STEPS, nodata)
    for mode in ("update", "complete"):
        c[f"multi_agg_plain_chain_{mode}"] = (
            lambda df: b_plain(df).groupBy("c").agg(F.count("*").alias("n")),
            mode,
            PLAIN_STEPS[:2],
            None,
        )
    # stateFormatVersion
    for ver in ("1", "2"):
        c[f"state_format_v{ver}_plain_update"] = (
            b_plain,
            "update",
            PLAIN_STEPS[:2],
            {"spark.sql.streaming.aggregation.stateFormatVersion": ver},
        )
    return c


# ------------------------------------------------------------------------------------------------ non-stream cases
def expansion_cases(spark):
    out = {}
    cases = {
        "expansion_10s_5s": ("10 seconds", "5 seconds", [1, 3, 5, 7, 10, 12]),
        "expansion_10s_5s_negative": ("10 seconds", "5 seconds", [-1, -5, -7, -10, -12]),
        "expansion_10s_4s_not_dividing": ("10 seconds", "4 seconds", [1, 3, 4, 9, 10, 11]),
        "expansion_10s_4s_negative": ("10 seconds", "4 seconds", [-1, -3, -9, -10]),
        "expansion_10s_3s_not_dividing": ("10 seconds", "3 seconds", [0, 1, 2, 9, 10]),
        "expansion_10s_10s_tumbling_negative": ("10 seconds", "10 seconds", [-1, -10, -11, 0, 9, 10]),
    }
    for name, (dur, slide, ts_list) in cases.items():
        df = spark.createDataFrame([(t,) for t in ts_list], "t long").withColumn("ts", F.timestamp_seconds("t"))
        # No ORDER BY: the Expand operator's projection order per input row is what is recorded.
        r = df.select("t", F.window("ts", dur, slide).alias("w")).select(
            "t", F.col("w.start").cast("long").alias("ws"), F.col("w.end").cast("long").alias("we")
        )
        out[name] = {"window": dur, "slide": slide, "rows": [x.asDict() for x in r.collect()]}
    # Batch session windows: gap handling (null, zero, negative, dynamic), merge of an ordered input.
    sd = spark.createDataFrame(
        [
            ("a", 1, "5 seconds"),
            ("a", 4, "5 seconds"),
            ("a", 20, "0 seconds"),
            ("a", 21, "-3 seconds"),
            ("a", 22, None),
            ("a", None, "5 seconds"),
            ("a", 8, "5 seconds"),
        ],
        "k string, t long, g string",
    ).withColumn("ts", F.timestamp_seconds("t"))
    r = sess_fmt(sd.groupBy("k", F.session_window("ts", F.col("g"))).agg(F.count("*").alias("c")), ["c"])
    out["expansion_session_batch_gap_column"] = {"rows": sorted([x.asDict() for x in r.collect()], key=str)}
    r = sess_fmt(sd.groupBy("k", F.session_window("ts", "5 seconds")).agg(F.count("*").alias("c")), ["c"])
    out["expansion_session_batch_gap_5s"] = {"rows": sorted([x.asDict() for x in r.collect()], key=str)}
    return out


AGG_FNS = [
    ("count_star", "count(*)"),
    ("count_col", "count(v)"),
    ("count_distinct", "count(DISTINCT v)"),
    ("count_distinct_two_cols", "count(DISTINCT v, t)"),
    ("sum_distinct", "sum(DISTINCT v)"),
    ("avg_distinct", "avg(DISTINCT v)"),
    ("sum", "sum(v)"),
    ("avg", "avg(v)"),
    ("min", "min(v)"),
    ("max", "max(v)"),
    ("first", "first(v)"),
    ("last", "last(v)"),
    ("first_ignore_nulls", "first(v, true)"),
    ("any_value", "any_value(v)"),
    ("approx_count_distinct", "approx_count_distinct(v)"),
    ("collect_list", "collect_list(v)"),
    ("collect_set", "collect_set(v)"),
    ("percentile_approx", "percentile_approx(v, 0.5)"),
    ("percentile", "percentile(v, 0.5)"),
    ("median", "median(v)"),
    ("mode", "mode(v)"),
    ("max_by", "max_by(v, t)"),
    ("min_by", "min_by(v, t)"),
    ("stddev", "stddev(v)"),
    ("var_pop", "var_pop(v)"),
    ("corr", "corr(v, t)"),
    ("bool_and", "bool_and(v > 1)"),
    ("bit_and", "bit_and(v)"),
    ("string_agg", "string_agg(g, ',')"),
    ("listagg_distinct", "listagg(DISTINCT g, ',')"),
    ("hll_sketch_agg", "hex(hll_sketch_agg(v))"),
    ("count_min_sketch", "hex(count_min_sketch(v, 0.1D, 0.1D, 1))"),
    ("histogram_numeric", "histogram_numeric(v, 3)"),
    ("try_sum", "try_sum(v)"),
    ("sum_filter_where", "sum(v) FILTER (WHERE v > 5)"),
    ("count_distinct_filter_where", "count(DISTINCT v) FILTER (WHERE v > 5)"),
    ("first_value_order_by_within_group", "percentile_cont(0.5) WITHIN GROUP (ORDER BY v)"),
]
AGG_QUERY_FORMS = [
    ("rollup", "SELECT k, count(*) AS c FROM src GROUP BY ROLLUP(k)"),
    ("cube", "SELECT k, v, count(*) AS c FROM src GROUP BY CUBE(k, v)"),
    ("grouping_sets", "SELECT k, v, count(*) AS c FROM src GROUP BY GROUPING SETS ((k), (v))"),
    ("select_distinct", "SELECT DISTINCT k FROM src"),
    ("having", "SELECT k, count(*) AS c FROM src GROUP BY k HAVING count(*) > 1"),
    ("group_by_expr", "SELECT k || 'x' AS kx, count(*) AS c FROM src GROUP BY k || 'x'"),
    (
        "group_by_float_key_nan_negzero",
        "SELECT CASE v WHEN 5 THEN CAST('-0.0' AS DOUBLE) WHEN 7 THEN CAST('0.0' AS DOUBLE) "
        "ELSE CAST('NaN' AS DOUBLE) END AS d, count(*) AS c FROM src GROUP BY 1",
    ),
]


def agg_fn_cases(spark):
    out = {}
    rows = [
        row("a", 1, 5, "x"),
        row("a", 2, 7, "y"),
        row("b", 3, 1, "x"),
        row("a", 4, None, "x"),
    ]

    def one(label, sql, mode, conf=None):
        tmp = tempfile.mkdtemp()
        for k, v in (conf or {}).items():
            spark.conf.set(k, v)
        try:
            src, ckpt = os.path.join(tmp, "src"), os.path.join(tmp, "ckpt")
            os.makedirs(src)
            with open(os.path.join(src, "p0.json"), "w") as f:
                for r in rows:
                    f.write(json.dumps(r) + "\n")
            captured, schemas = [], []

            sink_errors = []

            def sink(b, bid):
                try:
                    schemas.append(schema_of(b))
                    captured.append([json.loads(x) for x in b.toJSON().collect()])
                except Exception as e:
                    sink_errors.append(chain(e))
                    raise

            try:
                df = ts_df(spark.readStream.schema(SRC_SCHEMA).json(src))
                df.createOrReplaceTempView("src")
                q = (
                    spark.sql(sql)
                    .writeStream.outputMode(mode)
                    .option("checkpointLocation", ckpt)
                    .foreachBatch(sink)
                    .start()
                )
            except Exception as e:
                return {"sql": sql, "mode": mode, "outcome": "refused_at_start", "errors": chain(e)}
            try:
                q.processAllAvailable()
                time.sleep(0.5)
                return {
                    "sql": sql,
                    "mode": mode,
                    "outcome": "ran",
                    "schema": schemas[0] if schemas else None,
                    "rows": sorted(captured[0], key=lambda r: json.dumps(r, sort_keys=True)) if captured else [],
                }
            except Exception as e:
                return {
                    "sql": sql,
                    "mode": mode,
                    "outcome": "failed_at_run",
                    "errors": sink_errors[0] if sink_errors else chain(e),
                }
            finally:
                with contextlib.suppress(Exception):
                    q.stop()
        finally:
            for k in conf or {}:
                spark.conf.unset(k)
            shutil.rmtree(tmp, ignore_errors=True)

    for label, expr in AGG_FNS:
        sql = f"SELECT k, {expr} AS r FROM src GROUP BY k"
        out[f"agg_fn_{label}_update"] = one(label, sql, "update")
    for label in ("count_distinct", "collect_list", "percentile_approx", "first", "approx_count_distinct"):
        expr = dict(AGG_FNS)[label]
        out[f"agg_fn_{label}_complete"] = one(label, f"SELECT k, {expr} AS r FROM src GROUP BY k", "complete")
    ovf = (
        "SELECT k, sum(CASE WHEN v IS NULL THEN CAST(9223372036854775807 AS BIGINT) "
        "ELSE CAST(9223372036854775807 AS BIGINT) END) AS r FROM src GROUP BY k"
    )
    out["agg_fn_sum_long_overflow_update_ansi_on"] = one("ovf", ovf, "update", {"spark.sql.ansi.enabled": "true"})
    out["agg_fn_sum_long_overflow_update_ansi_off"] = one("ovf", ovf, "update", {"spark.sql.ansi.enabled": "false"})
    for label, sql in AGG_QUERY_FORMS:
        out[f"agg_fn_form_{label}_update"] = one(label, sql, "update")
        out[f"agg_fn_form_{label}_complete"] = one(label, sql, "complete")
    return out


# ------------------------------------------------------------------------------------------------ restart cases
def ro_win10(df):
    return df.groupBy(F.window("ts", "10 seconds")).agg(F.count("*").alias("c")), "update"


def ro_win20(df):
    return df.groupBy(F.window("ts", "20 seconds")).agg(F.count("*").alias("c")), "update"


def ro_slide(df):
    return df.groupBy(F.window("ts", "10 seconds", "5 seconds")).agg(F.count("*").alias("c")), "update"


def ro_win10_k(df):
    return df.groupBy(F.window("ts", "10 seconds"), "k").agg(F.count("*").alias("c")), "update"


def ro_win10_avg(df):
    return df.groupBy(F.window("ts", "10 seconds")).agg(F.avg("v").alias("c")), "update"


def ro_win10_max(df):
    return df.groupBy(F.window("ts", "10 seconds")).agg(F.max("v").alias("c")), "update"


def ro_win10_count_distinct_free(df):
    return df.groupBy(F.window("ts", "10 seconds")).agg(
        F.count("*").alias("c"), F.collect_list("v").alias("l")
    ), "update"


def ro_sess5(df):
    return df.groupBy("k", F.session_window("ts", "5 seconds")).agg(F.count("*").alias("c")), "complete"


def ro_sess10(df):
    return df.groupBy("k", F.session_window("ts", "10 seconds")).agg(F.count("*").alias("c")), "complete"


def ro_sess5_append(df):
    out = df.withWatermark("ts", "1 second").groupBy("k", F.session_window("ts", "5 seconds"))
    return out.agg(F.count("*").alias("c")), "append"


def ro_sess5_complete(df):
    return ro_sess5_append(df)[0], "complete"


def ro_sess5_sum(df):
    return df.groupBy("k", F.session_window("ts", "5 seconds")).agg(
        F.count("*").alias("c"), F.sum("v").alias("s")
    ), "complete"


def ro_plain_k_complete(df):
    return df.groupBy("k").agg(F.count("*").alias("c")), "complete"


def ro_plain_k_update(df):
    return df.groupBy("k").agg(F.count("*").alias("c")), "update"


def ro_plain_count_distinct(df):
    return df.groupBy("k").agg(F.count_distinct("v").alias("c")), "update"


RESTART = [
    ("restart_tumbling_10s_to_20s", ro_win10, ro_win20, {}),
    ("restart_tumbling_to_sliding", ro_win10, ro_slide, {}),
    ("restart_tumbling_add_key", ro_win10, ro_win10_k, {}),
    ("restart_tumbling_count_to_avg", ro_win10, ro_win10_avg, {}),
    ("restart_tumbling_count_to_max", ro_win10, ro_win10_max, {}),
    ("restart_tumbling_add_collect_list", ro_win10, ro_win10_count_distinct_free, {}),
    ("restart_tumbling_to_session", ro_win10, ro_sess5, {}),
    ("restart_session_to_tumbling", ro_sess5, ro_win10, {}),
    ("restart_session_gap_5s_to_10s", ro_sess5, ro_sess10, {}),
    ("restart_session_add_sum", ro_sess5, ro_sess5_sum, {}),
    # The first run emits and evicts a@1 and b@3. The second reads the same rows again: a@1 and b@3 are late for the
    # watermark 11 and are dropped, in complete mode too, so neither session is shown.
    ("restart_session_append_to_complete", ro_sess5_append, ro_sess5_complete, {}),
    ("restart_plain_update_to_complete", ro_plain_k_update, ro_plain_k_complete, {}),
    ("restart_plain_count_to_count_distinct", ro_plain_k_update, ro_plain_count_distinct, {}),
]
RESTART_ROWS = [row("a", 1, 5), row("b", 3, 7), row("a", 12, None)]


def restart_case(spark, name, base, changed, conf):
    tmp = tempfile.mkdtemp()

    def run(query, n):
        src, ckpt = os.path.join(tmp, "src"), os.path.join(tmp, "ckpt")
        os.makedirs(src, exist_ok=True)
        with open(os.path.join(src, f"p{n}.json"), "w") as f:
            for r in RESTART_ROWS:
                f.write(json.dumps(r) + "\n")
        captured = []
        df = ts_df(spark.readStream.schema(SRC_SCHEMA).json(src))
        out, mode = query(df)
        q = (
            out.writeStream.outputMode(mode)
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .foreachBatch(
                lambda b, i: captured.append(
                    {"batchId": i, "rows": sorted([x.asDict(recursive=True) for x in b.collect()], key=str)}
                )
            )
            .start()
        )
        q.awaitTermination()
        return captured

    try:
        run(base, 0)
        try:
            cap = run(changed, 1)
            res = {"outcome": "started", "restart_batches": cap}
        except Exception as e:
            res = {"outcome": "refused", "errors": chain(e)}
        return {"base": base.__name__, "restart": changed.__name__, **res}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def state_format_extras(spark):
    """Offset-log record of the format version, restart with a different version, state layout per version."""
    out = {}
    for ver in ("1", "2"):
        tmp = tempfile.mkdtemp()
        try:
            src, ckpt = os.path.join(tmp, "src"), os.path.join(tmp, "ckpt")
            os.makedirs(src)
            spark.conf.set("spark.sql.streaming.aggregation.stateFormatVersion", ver)
            with open(os.path.join(src, "p0.json"), "w") as f:
                for r in [row("a", 1, 5), row("b", 2, 7), row("a", 3, 2)]:
                    f.write(json.dumps(r) + "\n")
            q = (
                ts_df(spark.readStream.schema(SRC_SCHEMA).json(src))
                .groupBy("k")
                .agg(F.count("*").alias("c"), F.sum("v").alias("s"))
                .writeStream.outputMode("update")
                .option("checkpointLocation", ckpt)
                .trigger(availableNow=True)
                .foreachBatch(lambda b, i: b.write.format("noop").mode("overwrite").save())
                .start()
            )
            q.awaitTermination()
            with open(os.path.join(ckpt, "offsets", "0")) as f:
                offs = f.read().splitlines()
            meta = json.loads(offs[1]) if len(offs) > 1 else {}
            ent = {
                "offset_log_conf_stateFormatVersion": meta.get("conf", {}).get(
                    "spark.sql.streaming.aggregation.stateFormatVersion"
                ),
                "offset_log_conf_keys": sorted(meta.get("conf", {})),
            }
            try:
                sdf = spark.read.format("statestore").load(ckpt)
                ent["statestore_reader_schema"] = sdf.schema.simpleString()
                ent["statestore_rows"] = sorted([x.asDict(recursive=True) for x in sdf.collect()], key=str)
            except Exception as e:
                ent["statestore_reader_error"] = chain(e)
            # Restart with the OTHER version: which one wins?
            other = "2" if ver == "1" else "1"
            spark.conf.set("spark.sql.streaming.aggregation.stateFormatVersion", other)
            with open(os.path.join(src, "p1.json"), "w") as f:
                f.write(json.dumps(row("a", 4, 1)) + "\n")
            captured = []
            q = (
                ts_df(spark.readStream.schema(SRC_SCHEMA).json(src))
                .groupBy("k")
                .agg(F.count("*").alias("c"), F.sum("v").alias("s"))
                .writeStream.outputMode("update")
                .option("checkpointLocation", ckpt)
                .trigger(availableNow=True)
                .foreachBatch(lambda b, i, cap=captured: cap.append([x.asDict() for x in b.collect()]))
                .start()
            )
            q.awaitTermination()
            ent["restart_with_other_version"] = {"conf": other, "batches": captured}
            out[f"state_format_v{ver}_layout"] = ent
        except Exception as e:
            out[f"state_format_v{ver}_layout"] = {"error": chain(e)}
        finally:
            spark.conf.unset("spark.sql.streaming.aggregation.stateFormatVersion")
            shutil.rmtree(tmp, ignore_errors=True)
    return out


def log(msg):
    """Progress lines only with S12_VERBOSE=1: spark-submit merges Python stderr into stdout, the fixture's stream."""
    if os.environ.get("S12_VERBOSE"):
        print(msg, flush=True)


def conf_get(spark, k):
    try:
        return spark.conf.get(k)
    except Exception as e:
        return f"<error {type(e).__name__}>"


def main() -> None:
    spark = (
        SparkSession.builder.appName("stream-aggregation-goldens")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    only = [p for p in os.environ.get("S12_ONLY", "").split(",") if p]

    def want(name):
        return not only or any(name.startswith(p) for p in only)

    def want_group(group):
        # A prefix may name the group or one of its cases.
        return not only or any(group.startswith(p) or p.startswith(group) for p in only)

    result = {}
    for name, (build, mode, steps, conf) in stream_cases().items():
        if want(name):
            log(f"case {name}")
            result[name] = run_stream(spark, build, mode, steps, conf)
    if want_group("expansion"):
        result.update(expansion_cases(spark))
    if want_group("agg_fn"):
        for k, v in agg_fn_cases(spark).items():
            if want(k) or want("agg_fn"):
                log(f"case {k}")
                result[k] = v
    for name, base, changed, conf in RESTART:
        if want(name):
            log(f"case {name}")
            result[name] = restart_case(spark, name, base, changed, conf)
    if want_group("state_format"):
        result.update(state_format_extras(spark))
    result["_meta"] = {
        "spark_version": spark.version,
        "src_schema": SRC_SCHEMA,
        "shuffle_partitions": 1,
        "session_timezone": "UTC",
        "stateOperators_keys": sorted(META["stateOperators_keys"]),
        "stateOperators_customMetrics_keys": sorted(META["stateOperators_customMetrics_keys"]),
        "volatile_fields_dropped": sorted(VOLATILE),
        "confs": {
            k: conf_get(spark, k)
            for k in (
                "spark.sql.streaming.aggregation.stateFormatVersion",
                "spark.sql.streaming.sessionWindow.stateFormatVersion",
                "spark.sql.streaming.statefulOperator.allowMultiple",
                "spark.sql.streaming.statefulOperator.checkCorrectness.enabled",
                "spark.sql.streaming.noDataMicroBatches.enabled",
                "spark.sql.streaming.stateStore.stateSchemaCheck",
                "spark.sql.ansi.enabled",
            )
        },
    }
    text = json.dumps(result, indent=1, sort_keys=True, default=str) + "\n"
    out = os.environ.get("S12_OUT")
    if out:
        with open(out, "w") as f:
            f.write(text)
    else:
        sys.stdout.write(text)
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())

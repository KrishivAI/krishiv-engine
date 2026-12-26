# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming watermark and output-mode goldens (0.4 row S5, step 0) from a real Spark run.

Output: tests/spark-golden/streaming/watermark/spark-<ver>.json. Every value in it is observed from the run.

Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_watermark_goldens.py --version 4.2.0

Each stream input is a JSON file source directory. A step writes at most one file per stream, then runs the
query once with `trigger(availableNow=True)` from the same checkpoint, so every step's files are read by the
first batch of that run (no race between the writer and a running trigger). For every batch that ran (a
`foreachBatch` call, including the no-data batches Spark runs to move the watermark or evict state) the
generator records the batch id, input rows, the event-time block of its progress, per stateful operator the
rows dropped by the watermark, rows total, updated and removed, and the rows the batch emitted (sorted). Window
values are written `start/end`. The session time zone and the Python process time zone are UTC.

The run is a classic PySpark session, not Spark Connect: a Connect server pickles the `foreachBatch` callback and
runs it in its own Python worker (`pyspark/sql/connect/streaming/worker/foreach_batch_worker.py`), so the rows it
collects would not reach this script.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "streaming" / "watermark"
FORMAT_VERSION = 1
SCHEMA = "k STRING, ts TIMESTAMP"
T0 = "2026-01-01 00:00:"


def ts(sec: float) -> str:
    """Event time `sec` seconds after 2026-01-01 00:00:00 UTC (sub-second digits kept)."""
    whole = int(sec)
    frac = f"{sec - whole:.6f}"[1:] if sec != whole else ""
    return f"{T0}{whole:02d}{frac}" if whole < 60 else f"2026-01-01 00:{whole // 60:02d}:{whole % 60:02d}{frac}"


def error_of(exc: BaseException) -> dict:
    get = lambda name: getattr(exc, name)() if hasattr(exc, name) else None  # noqa: E731
    cond = get("getCondition") or get("getErrorClass")
    msg = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
    return {
        "kind": "error",
        "python_type": type(exc).__name__,
        "condition": cond,
        "sqlstate": get("getSqlState"),
        "parameters": get("getMessageParameters"),
        "message": msg,
    }


def progress_entry(p: dict) -> dict:
    return {
        "batchId": p["batchId"],
        "numInputRows": p["numInputRows"],
        "eventTime": p.get("eventTime", {}),
        "stateOperators": [
            {
                "operatorName": s.get("operatorName"),
                "numRowsTotal": s.get("numRowsTotal"),
                "numRowsUpdated": s.get("numRowsUpdated"),
                "numRowsRemoved": s.get("numRowsRemoved"),
                "numRowsDroppedByWatermark": s.get("numRowsDroppedByWatermark"),
            }
            for s in p.get("stateOperators", [])
        ],
    }


def cell(v) -> str | None:
    if v is None:
        return None
    if hasattr(v, "start") and hasattr(v, "end"):
        return f"{cell(v.start)}/{cell(v.end)}"
    if hasattr(v, "isoformat"):
        return v.isoformat(sep=" ")
    return str(v)


def rows_of(df) -> list:
    rows = [[cell(v) for v in r] for r in df.collect()]
    return sorted(rows, key=lambda r: [x or "" for x in r])


# ---- query shapes -------------------------------------------------------------------------------------------


def schema_of(df) -> list[dict]:
    """The output columns of a query: name, type and nullability, as Spark analyzed them."""
    return [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields]


def q_window_count(F, s, delay="10 seconds"):
    return s[0].withWatermark("ts", delay).groupBy(F.window("ts", "10 seconds")).count()


def q_window_count_noagg_wm(F, s):
    return s[0].withWatermark("ts", "10 seconds").select("k", "ts")


def q_union_window_count(F, s):
    a = s[0].withWatermark("ts", "10 seconds")
    b = s[1].withWatermark("ts", "5 seconds")
    return a.unionByName(b).groupBy(F.window("ts", "10 seconds")).count()


def q_chained_windows(F, s):
    first = s[0].withWatermark("ts", "10 seconds").groupBy(F.window("ts", "10 seconds")).count()
    return first.groupBy(F.window(F.window_time("window"), "30 seconds")).agg(F.sum("count").alias("total"))


def q_group_k_no_wm(F, s):
    return s[0].groupBy("k").count()


def q_select(F, s):
    return s[0].select("k", "ts")


def q_dedup_no_wm(F, s):
    return s[0].dropDuplicates(["k"])


def q_dedup_wm(F, s):
    return s[0].withWatermark("ts", "10 seconds").dropDuplicates(["k", "ts"])


def q_sort_after_agg(F, s):
    return s[0].groupBy("k").count().orderBy("k")


def q_sort_no_agg(F, s):
    return s[0].orderBy("k")


def q_limit(F, s):
    return s[0].limit(2)


def q_join_no_wm(F, s):
    return s[0].join(s[1].withColumnRenamed("ts", "ts2"), "k")


def q_distinct_agg(F, s):
    return s[0].groupBy("k").agg(F.countDistinct("ts"))


# `Dataset.distinct()` is `dropDuplicates` (a Deduplicate node); only SQL `SELECT DISTINCT` makes a Distinct node.
def q_distinct_wm(F, s):
    s[0].withWatermark("ts", "10 seconds").createOrReplaceTempView("distinct_wm_v")
    return s[0].sparkSession.sql("SELECT DISTINCT ts, k FROM distinct_wm_v")


def q_distinct_no_wm(F, s):
    s[0].withWatermark("ts", "10 seconds").createOrReplaceTempView("distinct_no_wm_v")
    return s[0].sparkSession.sql("SELECT DISTINCT k FROM distinct_no_wm_v")


SHAPES = {
    "window_count_wm": q_window_count,
    "select_wm": q_window_count_noagg_wm,
    "group_k_no_wm": q_group_k_no_wm,
    "select": q_select,
    "dedup_no_wm": q_dedup_no_wm,
    "dedup_wm": q_dedup_wm,
    "sort_after_agg": q_sort_after_agg,
    "sort_no_agg": q_sort_no_agg,
    "limit": q_limit,
    "join_no_wm": q_join_no_wm,
    "chained_windows_wm": q_chained_windows,
    "union_window_count_wm": q_union_window_count,
    "distinct_wm": q_distinct_wm,
    "distinct_no_wm": q_distinct_no_wm,
    "count_distinct": q_distinct_agg,
}

# ---- scripted runs ------------------------------------------------------------------------------------------

E = lambda k, sec: {"k": k, "ts": ts(sec)}  # noqa: E731

STEPS_ONE = [
    [[E("a", 5), E("b", 12)]],
    [[E("c", 25)]],
    [[E("late", 3), E("d", 21)]],
    [[E("e", 40)]],
    [[E("late2", 14), E("f", 41)]],
]

RUNS: list[dict] = [
    {"id": "window-append", "shape": "window_count_wm", "mode": "append", "steps": STEPS_ONE},
    {"id": "window-update", "shape": "window_count_wm", "mode": "update", "steps": STEPS_ONE},
    {"id": "window-complete", "shape": "window_count_wm", "mode": "complete", "steps": STEPS_ONE},
    {"id": "stateless-wm-append", "shape": "select_wm", "mode": "append", "steps": STEPS_ONE},
    {
        "id": "sub-ms-event-time",
        "shape": "window_count_wm",
        "mode": "update",
        "steps": [[[E("a", 10.123456)]], [[E("b", 20.000999)]], [[E("c", 19.9995)]]],
    },
    {
        "id": "zero-delay",
        "shape": "window_count_wm",
        "shape_args": {"delay": "0 seconds"},
        "mode": "update",
        "steps": [[[E("a", 10)]], [[E("b", 9.999), E("c", 10)]], [[E("d", 30)]]],
    },
    {
        "id": "decreasing-max-no-regress",
        "shape": "window_count_wm",
        "mode": "update",
        "steps": [[[E("a", 30)]], [[E("b", 22)]], [[E("c", 35)]]],
    },
    {"id": "chained-append", "shape": "chained_windows_wm", "mode": "append", "steps": STEPS_ONE},
    {
        "id": "dedup-wm-append",
        "shape": "dedup_wm",
        "mode": "append",
        "steps": [[[E("a", 5), E("a", 5)]], [[E("a", 5), E("b", 30)]], [[E("c", 1)]]],
    },
    {
        # The start value 0 and the clamp at 0: rows at or before 1970-01-01 against a watermark of 0.
        "id": "pre-1970-event-time",
        "shape": "window_count_wm",
        "shape_args": {"delay": "0 seconds"},
        "mode": "update",
        "steps": [
            [[{"k": "a", "ts": "1969-12-31 23:59:50"}, {"k": "b", "ts": "1970-01-01 00:00:05"}]],
            [[{"k": "c", "ts": "1969-12-31 23:59:55"}, {"k": "d", "ts": "1969-12-31 23:59:59.999"}]],
            [[{"k": "e", "ts": "1969-12-31 23:59:00"}]],
        ],
    },
    {
        # Every value below 0: the operator's value is negative, the global value stays 0.
        "id": "all-pre-1970",
        "shape": "window_count_wm",
        "mode": "update",
        "steps": [
            [[{"k": "a", "ts": "1969-12-31 23:00:00"}]],
            [[{"k": "b", "ts": "1969-12-31 22:00:00"}]],
        ],
    },
]

UNION_STEPS = [
    [[E("a", 20)], []],  # only stream 0 has data
    [[], [E("b", 30)]],  # only stream 1
    [[E("c", 50)], [E("d", 40)]],
    [[E("late0", 33)], [E("late1", 31)]],
]
for policy in ("min", "max"):
    RUNS.append(
        {
            "id": f"union-policy-{policy}",
            "shape": "union_window_count_wm",
            "mode": "append",
            "streams": 2,
            "conf": {"spark.sql.streaming.multipleWatermarkPolicy": policy},
            "steps": UNION_STEPS,
        }
    )
RUNS.append(
    {
        "id": "union-policy-MAX-uppercase",
        "shape": "union_window_count_wm",
        "mode": "append",
        "streams": 2,
        "conf": {"spark.sql.streaming.multipleWatermarkPolicy": "MAX"},
        "steps": UNION_STEPS[:2],
    }
)

DELAY_CASES = [
    "10 seconds",
    "0 seconds",
    "1 minute 500 milliseconds",
    "interval 2 seconds",
    "-1 seconds",
    "1 month",
    "abc",
]
POLICY_VALUES = ["min", "max", "Max", "foo", ""]


def write_step(dirs, step, n):
    for i, rows in enumerate(step):
        if not rows:
            continue
        path = dirs[i] / f"part-{n:04d}.json"
        tmp = dirs[i] / f".tmp-{n:04d}"
        tmp.write_text("".join(json.dumps(r) + "\n" for r in rows))
        tmp.rename(path)


def run_scripted(spark, F, run, work: pathlib.Path) -> dict:
    nstreams = run.get("streams", 1)
    dirs = [work / run["id"] / f"in{i}" for i in range(nstreams)]
    for d in dirs:
        d.mkdir(parents=True)
    ckpt = str(work / run["id"] / "ckpt")
    saved = {k: spark.conf.get(k, None) for k in run.get("conf", {})}
    for k, v in run.get("conf", {}).items():
        spark.conf.set(k, v)
    emitted: dict[int, list] = {}

    def on_batch(df, batch_id):
        emitted[batch_id] = rows_of(df)

    try:
        steps_out = []
        schema: list[dict] = []
        for n, step in enumerate(run["steps"]):
            write_step(dirs, step, n)
            sources = [spark.readStream.schema(SCHEMA).json(str(d)) for d in dirs]
            df = SHAPES[run["shape"]](F, sources, **run.get("shape_args", {}))
            schema = schema_of(df)
            q = (
                df.writeStream.foreachBatch(on_batch)
                .outputMode(run["mode"])
                .option("checkpointLocation", ckpt)
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
            batches = []
            for p in q.recentProgress:
                if p["batchId"] in emitted and all(b["batchId"] != p["batchId"] for b in batches):
                    batches.append({**progress_entry(p), "emitted": emitted[p["batchId"]]})
            steps_out.append({"input": step, "batches": batches})
        return {"kind": "steps", "schema": schema, "steps": steps_out}
    except Exception as exc:
        return error_of(exc)
    finally:
        for k, v in saved.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)


def try_start(spark, F, shape, mode, work: pathlib.Path) -> dict:
    dirs = [work / "matrix" / f"{shape}-{mode}-in{i}" for i in range(2)]
    for d in dirs:
        d.mkdir(parents=True)
    sources = [spark.readStream.schema(SCHEMA).json(str(d)) for d in dirs]
    try:
        df = SHAPES[shape](F, sources)
        q = df.writeStream.format("memory").queryName(f"m_{shape}_{mode}").outputMode(mode).start()
        q.stop()
        return {"kind": "started"}
    except Exception as exc:
        return error_of(exc)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    args = ap.parse_args()
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("krishiv-watermark-goldens")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    if spark.version != args.version:
        raise SystemExit(f"Spark is {spark.version}, expected {args.version}")
    spark.sparkContext.setLogLevel("ERROR")

    work = pathlib.Path(tempfile.mkdtemp(prefix="krishiv-wm-"))
    try:
        runs: list[dict] = []
        for run in RUNS:
            print("run", run["id"], flush=True)
            runs.append({**run, "observed": run_scripted(spark, F, run, work)})

        matrix: list[dict] = []
        for shape in SHAPES:
            for mode in ("append", "update", "complete"):
                matrix.append({"shape": shape, "mode": mode, "observed": try_start(spark, F, shape, mode, work)})

        delays: list[dict] = []
        empty = spark.readStream.schema(SCHEMA).json(str(work / "matrix" / "select-append-in0"))
        for d in DELAY_CASES:
            try:
                empty.withWatermark("ts", d).schema  # noqa: B018 - forces analysis
                delays.append({"delay": d, "observed": {"kind": "ok"}})
            except Exception as exc:
                delays.append({"delay": d, "observed": error_of(exc)})
        try:
            empty.withWatermark("k", "1 second").schema  # noqa: B018
            delays.append({"delay": "1 second", "column": "k (STRING)", "observed": {"kind": "ok"}})
        except Exception as exc:
            delays.append({"delay": "1 second", "column": "k (STRING)", "observed": error_of(exc)})

        policies: list[dict] = []
        for v in POLICY_VALUES:
            try:
                spark.conf.set("spark.sql.streaming.multipleWatermarkPolicy", v)
                policies.append(
                    {
                        "value": v,
                        "observed": {
                            "kind": "ok",
                            "read_back": spark.conf.get("spark.sql.streaming.multipleWatermarkPolicy"),
                        },
                    }
                )
            except Exception as exc:
                policies.append({"value": v, "observed": error_of(exc)})
            finally:
                spark.conf.unset("spark.sql.streaming.multipleWatermarkPolicy")
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = {
        "format_version": FORMAT_VERSION,
        "spark_version": args.version,
        "status": "oracle",
        "generator": "tests/scripts/gen_streaming_watermark_goldens.py",
        "mode": "local[2], in-memory catalog, session time zone UTC, shuffle partitions 2",
        "runs": runs,
        "output_mode_matrix": matrix,
        "withWatermark_delay": delays,
        "multipleWatermarkPolicy_conf": policies,
    }
    path = OUT_DIR / f"spark-{args.version}.json"
    path.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    print("wrote", path)


if __name__ == "__main__":
    main()

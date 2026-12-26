# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming deduplication goldens (P4-T032, step 0) from a real Spark run.

Output: tests/spark-golden/streaming/dedup/spark-<ver>.json. Every value in it is observed from the run.

Usage: inside the pinned apache/spark image, see the README next to the output.

The input is a JSON file source directory `(k, t, v)`. Scripted runs work as in the join goldens (whose helpers this
script imports): a step writes at most one file, then the query runs once with `trigger(availableNow=True)` from the
same checkpoint. Per batch: the progress (input rows, event-time block, the state operators' rows total, updated,
removed, dropped by the watermark, and `numDroppedDuplicateRows`) and the rows emitted, sorted. Event times are
seconds after 2026-01-01 00:00:00 UTC; session and process time zone UTC.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import tempfile
import time

from gen_streaming_join_goldens import error_of, progress_entry, rows_of, ts, write_step

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "streaming" / "dedup"
FORMAT_VERSION = 1
SCHEMA = "k STRING, t TIMESTAMP, v STRING"
SCHEMA_DOUBLE = "k DOUBLE, t TIMESTAMP, v STRING"


def E(k, sec, v="x"):
    return {"k": k, "t": ts(sec), "v": v}


# ---- query shapes: a function of the input stream -------------------------------------------------------------


def wm(df):
    return df.withWatermark("t", "10 seconds")


SHAPES = {
    # dropDuplicates
    "dd_key": lambda F, s: s.dropDuplicates(["k"]),
    "dd_key_wm": lambda F, s: wm(s).dropDuplicates(["k"]),
    "dd_key_time_wm": lambda F, s: wm(s).dropDuplicates(["k", "t"]),
    "dd_time_wm": lambda F, s: wm(s).dropDuplicates(["t"]),
    "dd_all": lambda F, s: s.dropDuplicates(),
    "dd_all_wm": lambda F, s: wm(s).dropDuplicates(),
    "dd_window_wm": lambda F, s: (
        wm(s).withColumn("w", F.window("t", "10 seconds")).drop("t").dropDuplicates(["k", "w"])
    ),
    "dd_upper_case": lambda F, s: s.dropDuplicates(["K"]),
    "dd_twice_named": lambda F, s: s.dropDuplicates(["k", "k"]),
    "dd_empty_list": lambda F, s: s.dropDuplicates([]),
    "dd_missing": lambda F, s: s.dropDuplicates(["nope"]),
    "distinct_wm": lambda F, s: wm(s).distinct(),
    # dropDuplicatesWithinWatermark
    "ww_key_wm": lambda F, s: wm(s).dropDuplicatesWithinWatermark(["k"]),
    "ww_all_wm": lambda F, s: wm(s).dropDuplicatesWithinWatermark(),
    "ww_key_time_wm": lambda F, s: wm(s).dropDuplicatesWithinWatermark(["k", "t"]),
    "ww_empty_list_wm": lambda F, s: wm(s).dropDuplicatesWithinWatermark([]),
    "ww_missing_wm": lambda F, s: wm(s).dropDuplicatesWithinWatermark(["nope"]),
    "ww_no_wm": lambda F, s: s.dropDuplicatesWithinWatermark(["k"]),
    "ww_zero_delay": lambda F, s: s.withWatermark("t", "0 seconds").dropDuplicatesWithinWatermark(["k"]),
    "ww_window_wm": lambda F, s: (
        wm(s).withColumn("w", F.window("t", "10 seconds")).drop("t").dropDuplicatesWithinWatermark(["k"])
    ),
    # chains
    "dd_then_count": lambda F, s: wm(s).dropDuplicates(["k", "t"]).groupBy(F.window("t", "10 seconds")).count(),
    "ww_then_count": lambda F, s: (
        wm(s).dropDuplicatesWithinWatermark(["k"]).groupBy(F.window("t", "10 seconds")).count()
    ),
    "count_then_dd": lambda F, s: wm(s).groupBy(F.window("t", "10 seconds"), "k").count().dropDuplicates(["window"]),
    "dd_then_dd": lambda F, s: wm(s).dropDuplicates(["k", "t"]).dropDuplicates(["t"]),
}

# ---- steps ------------------------------------------------------------------------------------------------------

STEPS_BASIC = [
    # batch 0: duplicates inside one batch (which value is kept), and one plain row.
    [[E("a", 15, "a1"), E("a", 15, "a2"), E("a", 16, "a3"), E("b", 17, "b1")]],
    # duplicates of stored keys: same time, later time, and a new key.
    [[E("a", 15, "a4"), E("b", 20, "b2"), E("c", 30, "c1")]],
    # the watermark is 20 now: a late duplicate, a late new key, a row exactly at the watermark, an advance to 50.
    [[E("a", 12, "late"), E("n", 13, "late"), E("m", 20, "at"), E("d", 60, "d1")]],
    # stored keys again after the watermark has passed them, then a far advance.
    [[E("a", 61, "a5"), E("c", 62, "c2"), E("f", 120, "f1")]],
    [[E("a", 121, "a6"), E("f", 122, "f2"), E("g", 300, "g1")]],
]

STEPS_EXPIRY = [
    # within-watermark expiry is event time + delay: "a" at 20 expires at 30, whatever later duplicates carry.
    [[E("a", 20, "a1")]],
    # a duplicate at 29 does not extend it; the watermark moves to 29, just below the expiry.
    [[E("a", 29, "a2"), E("z", 39, "z1")]],
    [[E("a", 35, "a3")]],
    # the watermark moves to exactly 30.
    [[E("y", 40, "y1")]],
    [[E("a", 36, "a4")]],
    # two rows of a new key out of order in one batch: does the first or the smallest time set the expiry?
    [[E("o", 55, "o1"), E("o", 42, "o2")]],
    [[E("x", 63, "x1")]],
    [[E("o", 64, "o3")]],
    [[E("x2", 75.5, "x2")]],
    [[E("o", 76, "o4")]],
]

STEPS_NULLS = [
    # NULL keys are equal to each other; NULL event times.
    [[E(None, 15, "n1"), E(None, 15, "n2"), E("a", None, "t1"), E("a", None, "t2")]],
    [[E(None, 16, "n3"), E("a", None, "t3"), E("a", 20, "a1"), E("b", 40, "b1")]],
    [[E(None, 200, "n4"), E("a", 200, "a2"), E("a", None, "t4")]],
    [[E(None, 400, "n5"), E("a", 400, "a3"), E("a", None, "t5")]],
]

STEPS_FLOAT = [
    [[E(0.0, 15, "p0"), E(-0.0, 15, "m0"), E("NaN", 15, "nan1"), E("NaN", 15, "nan2")]],
    [[E(-0.0, 16, "m1"), E("NaN", 16, "nan3"), E(1.5, 40, "z")]],
]

NO_DATA_BATCHES_OFF = {"spark.sql.streaming.noDataMicroBatches.enabled": "false"}

RUNS: list[dict] = []
for name in SHAPES:
    if name in ("dd_missing", "ww_missing_wm", "ww_no_wm"):
        continue
    RUNS.append({"id": f"{name}-basic", "shape": name, "steps": STEPS_BASIC})
for name in ("ww_key_wm", "ww_zero_delay", "dd_key_time_wm", "dd_key_wm"):
    RUNS.append({"id": f"{name}-expiry", "shape": name, "steps": STEPS_EXPIRY})
for name in ("ww_key_wm", "ww_all_wm", "dd_key", "dd_key_wm", "dd_key_time_wm", "dd_time_wm", "dd_window_wm"):
    RUNS.append({"id": f"{name}-nulls", "shape": name, "steps": STEPS_NULLS})
for name in ("dd_key", "ww_key_wm"):
    RUNS.append({"id": f"{name}-float", "shape": name, "schema": SCHEMA_DOUBLE, "steps": STEPS_FLOAT})
for name in ("ww_key_wm", "dd_key_time_wm"):
    for steps, label in ((STEPS_BASIC, "basic"), (STEPS_EXPIRY, "expiry")):
        RUNS.append({"id": f"{name}-{label}-no-data-off", "shape": name, "conf": NO_DATA_BATCHES_OFF, "steps": steps})
RUNS.append({"id": "dd_key_wm-update", "shape": "dd_key_wm", "mode": "update", "steps": STEPS_BASIC})
RUNS.append({"id": "ww_key_wm-update", "shape": "ww_key_wm", "mode": "update", "steps": STEPS_BASIC})


def dedup_progress(p: dict) -> dict:
    """The join goldens' progress entry plus the duplicate count of each state operator."""
    entry = progress_entry(p)
    for out, raw in zip(entry["stateOperators"], p.get("stateOperators", []), strict=True):
        out["numDroppedDuplicateRows"] = raw.get("customMetrics", {}).get("numDroppedDuplicateRows")
    return entry


def run_scripted(spark, F, run: dict, work: pathlib.Path) -> dict:
    src = work / run["id"] / "in"
    src.mkdir(parents=True)
    ckpt = str(work / run["id"] / "ckpt")
    emitted: dict[int, list] = {}

    def on_batch(df, batch_id):
        emitted[batch_id] = rows_of(df)

    conf = run.get("conf", {})
    for key, value in conf.items():
        spark.conf.set(key, value)
    try:
        steps_out = []
        for n, step in enumerate(run["steps"]):
            write_step([src], step, n)
            stream = spark.readStream.schema(run.get("schema", SCHEMA)).json(str(src))
            q = (
                SHAPES[run["shape"]](F, stream)
                .writeStream.foreachBatch(on_batch)
                .outputMode(run.get("mode", "append"))
                .option("checkpointLocation", ckpt)
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
            batches = []
            for p in q.recentProgress:
                if p["batchId"] in emitted and all(b["batchId"] != p["batchId"] for b in batches):
                    batches.append({**dedup_progress(p), "emitted": emitted[p["batchId"]]})
            steps_out.append({"input": step, "batches": batches})
        return {"kind": "steps", "steps": steps_out}
    except Exception as exc:
        return error_of(exc)
    finally:
        for key in conf:
            spark.conf.unset(key)


def support_matrix(spark, F, work: pathlib.Path) -> list[dict]:
    """Shape x output mode: `started`, or the error of building or starting the query."""
    out = []
    for name, make in SHAPES.items():
        for mode in ("append", "update", "complete"):
            src = work / "matrix" / f"{name}-{mode}"
            src.mkdir(parents=True)
            try:
                df = make(F, spark.readStream.schema(SCHEMA).json(str(src)))
                q = df.writeStream.format("memory").queryName(f"m_{name}_{mode}").outputMode(mode).start()
                q.stop()
                observed = {"kind": "started"}
            except Exception as exc:
                observed = error_of(exc)
            out.append({"shape": name, "mode": mode, "observed": observed})
    return out


def on_batch_input(spark, F) -> list[dict]:
    """The same shapes over a batch DataFrame: rows, or the error."""
    rows = [(r["k"], r["t"], r["v"]) for r in STEPS_BASIC[0][0]]
    df = (
        spark.createDataFrame(rows, "k STRING, t STRING, v STRING")
        .coalesce(1)
        .withColumn("t", F.col("t").cast("timestamp"))
    )
    out = []
    for name in ("dd_key_wm", "ww_key_wm", "ww_no_wm"):
        try:
            observed = {"kind": "rows", "rows": rows_of(SHAPES[name](F, df))}
        except Exception as exc:
            observed = error_of(exc)
        out.append({"shape": name, "observed": observed})
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    ap.add_argument("--only", help="run only the scripted runs whose id contains this text and print them")
    args = ap.parse_args()
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("krishiv-dedup-goldens")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    if spark.version != args.version:
        raise SystemExit(f"Spark is {spark.version}, expected {args.version}")
    spark.sparkContext.setLogLevel("ERROR")

    work = pathlib.Path(tempfile.mkdtemp(prefix="krishiv-dedup-"))
    try:
        runs = []
        for run in RUNS:
            if args.only and args.only not in run["id"]:
                continue
            print("run", run["id"], flush=True)
            runs.append({**run, "observed": run_scripted(spark, F, run, work)})
        if args.only:
            print(json.dumps(runs, indent=1))
            return
        support = support_matrix(spark, F, work)
        batch = on_batch_input(spark, F)
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = {
        "format_version": FORMAT_VERSION,
        "spark_version": args.version,
        "status": "oracle",
        "generator": "tests/scripts/gen_streaming_dedup_goldens.py",
        "mode": "local[2], in-memory catalog, session time zone UTC, shuffle partitions 2",
        "runs": runs,
        "support_matrix": support,
        "batch_input": batch,
    }
    path = OUT_DIR / f"spark-{args.version}.json"
    path.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    print("wrote", path)


if __name__ == "__main__":
    main()

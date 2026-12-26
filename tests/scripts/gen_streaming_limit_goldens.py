# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming LIMIT, ORDER BY and window-function goldens (P4-T034, step 0) from a real Spark run.

Output: tests/spark-golden/streaming/limit/spark-<ver>.json. Every value in it is observed from the run.

Usage: inside the pinned apache/spark image, see the README next to the output.

The input is a JSON file source directory `(k, t, v)`, one file per batch, so arrival order is the order of the rows
in the file. A run has two forms. By default every step writes one file and runs the query once from the same
checkpoint, so each step is a restart. With `one_run` all files are there first and one query reads one per batch. Per
batch: the progress (input rows, event time, the state operators' counters) and the rows emitted: sorted, or in
Spark's order for the shapes in ORDERED. Event times are seconds after 2026-01-01 00:00:00 UTC; time zone UTC.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import tempfile
import time

from gen_streaming_join_goldens import cell, error_of, progress_entry, rows_of, ts, write_step

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "streaming" / "limit"
FORMAT_VERSION = 1
SCHEMA = "k STRING, t TIMESTAMP, v STRING"


def E(k, sec, v="x"):
    return {"k": k, "t": ts(sec), "v": v}


# ---- query shapes: a function of the input stream -------------------------------------------------------------


def wm(df):
    return df.withWatermark("t", "10 seconds")


def windowed(F, s):
    return wm(s).groupBy(F.window("t", "10 seconds")).count()


def ranked(F, s, name, keep=2):
    from pyspark.sql import Window

    by = Window.partitionBy("k").orderBy("t")
    return s.withColumn("r", getattr(F, name)().over(by)).where(f"r <= {keep}")


SHAPES = {
    # LIMIT over rows
    "limit3": lambda F, s: s.limit(3),
    "limit0": lambda F, s: s.limit(0),
    "limit1": lambda F, s: s.limit(1),
    "limit3_wm": lambda F, s: wm(s).limit(3),
    "filter_limit3": lambda F, s: s.where("k <> 'b'").limit(3),
    "limit3_filter": lambda F, s: s.limit(3).where("k <> 'b'"),
    "limit3_limit2": lambda F, s: s.limit(3).limit(2),
    "limit2_limit3": lambda F, s: s.limit(2).limit(3),
    "limit3_filter_limit1": lambda F, s: s.limit(3).where("k <> 'a'").limit(1),
    # LIMIT with other stateful operators
    "dedup_limit3": lambda F, s: s.dropDuplicates(["k"]).limit(3),
    "limit3_dedup": lambda F, s: s.limit(3).dropDuplicates(["k"]),
    "limit3_count": lambda F, s: s.limit(3).groupBy("k").count(),
    "window_limit2": lambda F, s: windowed(F, s).limit(2),
    "count_limit100": lambda F, s: s.groupBy("k").count().limit(100),
    # ORDER BY
    "sort": lambda F, s: s.orderBy("t"),
    "sort_limit2": lambda F, s: s.orderBy("t").limit(2),
    "limit3_sort": lambda F, s: s.limit(3).orderBy("t"),
    "sort_within": lambda F, s: s.sortWithinPartitions("t"),
    "count_sort": lambda F, s: s.groupBy("k").count().orderBy(F.desc("count"), "k"),
    "count_sort_limit2": lambda F, s: s.groupBy("k").count().orderBy(F.desc("count"), "k").limit(2),
    "count_sort_limit0": lambda F, s: s.groupBy("k").count().orderBy(F.desc("count"), "k").limit(0),
    "window_sort_limit1": lambda F, s: windowed(F, s).orderBy(F.desc("window")).limit(1),
    # OFFSET
    "offset1": lambda F, s: s.offset(1),
    "offset1_limit2": lambda F, s: s.offset(1).limit(2),
    "count_sort_offset1": lambda F, s: s.groupBy("k").count().orderBy("k").offset(1),
    # window functions
    "row_number": lambda F, s: ranked(F, s, "row_number"),
    "rank": lambda F, s: ranked(F, s, "rank"),
    "dense_rank": lambda F, s: ranked(F, s, "dense_rank"),
    "row_number_wm": lambda F, s: ranked(F, wm(s), "row_number"),
}
# Shapes whose output order is Spark's to choose and is part of the answer.
ORDERED = {"count_sort", "count_sort_limit2", "count_sort_limit0", "window_sort_limit1", "limit3_sort"}

# ---- steps ------------------------------------------------------------------------------------------------------

# n = 3 is reached inside the second batch; the later ones bring only rows over the limit.
STEPS_ACROSS = [
    [[E("a", 15, "a1"), E("b", 14, "b1")]],
    [[E("c", 30, "c1"), E("a", 16, "a2"), E("d", 31, "d1")]],
    [[E("e", 60, "e1")]],
    [[E("a", 90, "a3"), E("f", 61, "f1")]],
]
# n = 3 is passed inside the first batch.
STEPS_INSIDE = [
    [[E("a", 15, "a1"), E("a", 14, "a2"), E("b", 13, "b1"), E("c", 12, "c1"), E("d", 11, "d1")]],
    [[E("e", 40, "e1")]],
]
# n = 3 is reached exactly at a batch's end.
STEPS_EXACT = [
    [[E("a", 15, "a1"), E("b", 14, "b1"), E("c", 13, "c1")]],
    [[E("d", 40, "d1"), E("a", 41, "a2")]],
]
# Equal and NULL rows count one by one.
STEPS_NULLS = [
    [[E(None, 15, None), E(None, 15, None)]],
    [[E("a", None, "a1"), E("a", None, "a1"), E("b", 20, "b1")]],
]
STEPS = {"across": STEPS_ACROSS, "inside": STEPS_INSIDE, "exact": STEPS_EXACT, "nulls": STEPS_NULLS}

APPEND_LIMITS = (
    "limit3",
    "limit0",
    "limit1",
    "limit3_wm",
    "filter_limit3",
    "limit3_filter",
    "limit3_limit2",
    "limit2_limit3",
    "limit3_filter_limit1",
    "dedup_limit3",
    "limit3_dedup",
    "window_limit2",
)
COMPLETE = (
    "limit3_count",
    "count_limit100",
    "count_sort",
    "count_sort_limit2",
    "count_sort_limit0",
    "window_sort_limit1",
)

RUNS: list[dict] = []


def add(shape, steps, mode="append", **extra):
    label = "".join(f"-{k}" for k in extra)
    RUNS.append({"id": f"{shape}-{steps}-{mode}{label}", "shape": shape, "mode": mode, **extra, "steps": STEPS[steps]})


for name in APPEND_LIMITS:
    add(name, "across")
for name in COMPLETE:
    add(name, "across", "complete")
for name in ("limit3", "limit0", "dedup_limit3"):
    add(name, "inside")
for name in ("limit3_count", "count_sort_limit2"):
    add(name, "inside", "complete")
add("limit3", "exact")
add("limit3", "nulls")
add("count_sort_limit2", "nulls", "complete")
for name in ("limit3", "limit3_wm", "window_limit2", "limit3_limit2"):
    add(name, "across", one_run=True)
for name in ("limit3_count", "count_sort_limit2"):
    add(name, "across", "complete", one_run=True)


def write_input(src: pathlib.Path, step, n: int) -> None:
    """One file, whose modification time follows the step: the file source reads oldest first."""
    write_step([src], step, n)
    path = src / f"part-{n:04d}.json"
    if path.exists():
        os.utime(path, (1_767_225_600 + n, 1_767_225_600 + n))


def run_scripted(spark, F, run: dict, work: pathlib.Path) -> dict:
    src = work / run["id"] / "in"
    src.mkdir(parents=True)
    ckpt = str(work / run["id"] / "ckpt")
    emitted: dict[int, list] = {}

    def on_batch(df, batch_id):
        if run["shape"] in ORDERED:
            emitted[batch_id] = [[cell(v) for v in r] for r in df.collect()]
        else:
            emitted[batch_id] = rows_of(df)

    def start():
        stream = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(str(src))
        q = (
            SHAPES[run["shape"]](F, stream)
            .writeStream.foreachBatch(on_batch)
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
        return batches

    try:
        if run.get("one_run"):
            for n, step in enumerate(run["steps"]):
                write_input(src, step, n)
            return {"kind": "one_run", "batches": start()}
        steps_out = []
        for n, step in enumerate(run["steps"]):
            write_input(src, step, n)
            steps_out.append({"input": step, "batches": start()})
        return {"kind": "steps", "steps": steps_out}
    except Exception as exc:
        return error_of(exc)


def support_matrix(spark, F, work: pathlib.Path) -> list[dict]:
    """Shape x output mode over one batch of rows: `ran`, or the error and the phase that gave it."""
    out = []
    for name, make in SHAPES.items():
        for mode in ("append", "update", "complete"):
            src = work / "matrix" / f"{name}-{mode}" / "in"
            src.mkdir(parents=True)
            write_input(src, STEPS_ACROSS[0], 0)
            phase = "build"
            try:
                df = make(F, spark.readStream.schema(SCHEMA).json(str(src)))
                phase = "start"
                writer = df.writeStream.foreachBatch(lambda batch, _: batch.collect()).outputMode(mode)
                q = writer.option("checkpointLocation", str(src.parent / "ckpt")).trigger(availableNow=True).start()
                phase = "run"
                q.awaitTermination()
                observed = {"kind": "ran"}
            except Exception as exc:
                observed = {**error_of(exc), "phase": phase}
            out.append({"shape": name, "mode": mode, "observed": observed})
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
        .appName("krishiv-limit-goldens")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    if spark.version != args.version:
        raise SystemExit(f"Spark is {spark.version}, expected {args.version}")
    spark.sparkContext.setLogLevel("ERROR")

    work = pathlib.Path(tempfile.mkdtemp(prefix="krishiv-limit-"))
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
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = {
        "format_version": FORMAT_VERSION,
        "spark_version": args.version,
        "status": "oracle",
        "generator": "tests/scripts/gen_streaming_limit_goldens.py",
        "mode": "local[2], in-memory catalog, session time zone UTC, shuffle partitions 2",
        "ordered_shapes": sorted(ORDERED),
        "runs": runs,
        "support_matrix": support,
    }
    path = OUT_DIR / f"spark-{args.version}.json"
    path.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    print("wrote", path)


if __name__ == "__main__":
    main()

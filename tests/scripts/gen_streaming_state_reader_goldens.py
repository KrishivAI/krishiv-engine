# SPDX-License-Identifier: Apache-2.0
"""Capture goldens of Spark's state data sources, `statestore` and `state-metadata`, from a real Spark run.

Output: tests/spark-golden/streaming/state-reader/spark-<ver>.json. Every value in it is observed from the run.
Usage: inside the pinned apache/spark image, see the README next to the output.

A case runs one deduplication over JSON files `(k, t)`, one file and one micro-batch per step, and then reads its
checkpoint. The steps are in the output, so a test can feed the same rows to another engine. Event times are seconds
after 2026-01-01 00:00:00 UTC.
"""

from __future__ import annotations

import json
import os
import pathlib

from streaming_golden_lib import error_of, main, scrub

CASES: dict = {}
SCHEMA = "k STRING, t TIMESTAMP"
STEPS: list[list[tuple[str | None, int]]] = [
    [("a", 15), ("a", 16), ("b", 17), (None, 18)],
    [("c", 30), ("a", 19)],
    [("d", 60)],
]
SHAPES = {
    "key": lambda F, s: s.dropDuplicates(["k"]),
    "key_time": lambda F, s: s.dropDuplicates(["k", "t"]),
    "all": lambda F, s: s.dropDuplicates(),
    "window": lambda F, s: s.withColumn("w", F.window("t", "10 seconds")).drop("t").dropDuplicates(["k", "w"]),
    "within_key": lambda F, s: s.dropDuplicatesWithinWatermark(["k"]),
    "within_all": lambda F, s: s.dropDuplicatesWithinWatermark(),
    "two": lambda F, s: s.dropDuplicates(["k", "t"]).dropDuplicates(["t"]),
}

# Queries that are not a deduplication, for `state-metadata` only.
OPERATORS = {
    "stateless": lambda F, s: s.where("k = 'a'"),
    "aggregate": lambda F, s: s.groupBy("k").count(),
    "aggregate-no-key": lambda F, s: s.groupBy().count(),
    "window-aggregate": lambda F, s: s.groupBy(F.window("t", "10 seconds"), "k").count(),
    "session-window": lambda F, s: s.groupBy(F.session_window("t", "10 seconds"), "k").count(),
    "session-window-no-key": lambda F, s: s.groupBy(F.session_window("t", "10 seconds")).count(),
    "inner-join": lambda F, s: joined(F, s, "inner"),
    "left-join": lambda F, s: joined(F, s, "left_outer"),
    "limit": lambda F, s: s.limit(3),
    "aggregate-after-dedup": lambda F, s: s.dropDuplicates(["k", "t"]).groupBy(F.window("t", "10 seconds")).count(),
}

# The operators whose rows never become final.
UPDATE = ("aggregate", "aggregate-no-key")


def joined(F, s, how: str):
    left, right = s.toDF("k", "t"), s.select(F.col("k").alias("k2"), F.col("t").alias("t2"))
    return left.join(right, F.expr("k = k2 AND t2 BETWEEN t AND t + INTERVAL 5 SECONDS"), how)


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def timestamp(second: int) -> str:
    return f"2026-01-01T00:{second // 60:02d}:{second % 60:02d}Z"


def feed(env, shape: str, steps=None, queries=SHAPES) -> None:
    """Runs `shape`, one micro-batch per step and no batch without data."""
    from pyspark.sql import functions as F

    env.spark.conf.set("spark.sql.streaming.noDataMicroBatches.enabled", "false")
    for rows in STEPS if steps is None else steps:
        path = env.input / f"part-{env.files:04d}.json"
        staged = env.work / "staged"
        staged.write_text("".join(json.dumps({"k": k, "t": timestamp(t)}) + "\n" for k, t in rows))
        os.utime(staged, (1_700_000_000 + 10 * env.files,) * 2)
        staged.rename(path)
        env.files += 1
        source = env.spark.readStream.schema(SCHEMA).json(str(env.input)).withWatermark("t", "10 seconds")
        query = (
            queries[shape](F, source)
            .writeStream.format("noop")
            .outputMode("update" if shape in UPDATE else "append")
            .option("checkpointLocation", env.ckpt)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()


def field_list(schema) -> list:
    return json.loads(schema.json())["fields"]


def read(env, source: str = "statestore", path: str | None = None, extra=(), **options) -> dict:
    """The schema and the sorted rows, or the error and the step that raised it."""
    frame = None
    try:
        frame = env.spark.read.format(source).options(**options).load(env.ckpt if path is None else path)
        frame = frame.select("*", *extra)
        rows = [json.loads(r) for r in frame.toJSON().collect()]
    except Exception as exc:
        at = "load" if frame is None else "collect"
        return {"at": at, "error": error_of(exc, str(env.work))}
    partitions = sorted({r.pop("partition_id") for r in rows if "partition_id" in r})
    out = {
        "schema": field_list(frame.schema),
        "rows": sorted(json.dumps(r, sort_keys=True) for r in rows),
    }
    if source == "statestore":
        out["partitions_within_range"] = all(0 <= p < 2 for p in partitions)
    return scrub(out, str(env.work))


def shape_case(shape: str):
    def run(env):
        feed(env, shape)
        out = {"steps": STEPS, "newest": read(env)}
        for batch in range(len(STEPS)):
            out[f"batch-{batch}"] = read(env, batchId=batch)
        out["metadata"] = read(env, "state-metadata", extra=["_numColsPrefixKey"])
        return out

    run.__name__ = f"rows_{shape}"
    run.__doc__ = f"The shape `{shape}`: the state after each batch, and the metadata."
    return run


for name in SHAPES:
    case(shape_case(name))


@case
def second_operator(env):
    """The operators of a chain by their id, the nearest to the sink first."""
    feed(env, "two")
    return {f"operator-{i}": read(env, operatorId=i) for i in range(3)}


@case
def options(env):
    """Each option check over one readable checkpoint of three batches."""
    feed(env, "key")
    sets = [
        {"batchId": "-1"},
        {"batchId": "3"},
        {"batchId": "99"},
        {"batchId": "x"},
        {"batchId": " 1 "},
        {"batchId": "+1"},
        {"batchId": ""},
        {"operatorId": "-1"},
        {"operatorId": "x"},
        {"operatorId": "7"},
        {"storeName": " "},
        {"storeName": " default "},
        {"storeName": "nope"},
        {"joinSide": "left"},
        {"joinSide": "LEFT"},
        {"joinSide": "both"},
        {"joinSide": "left", "storeName": "x"},
        {"stateVarName": "v"},
        {"readRegisteredTimers": "true"},
        {"readRegisteredTimers": "true", "stateVarName": "v"},
        {"readRegisteredTimers": "x"},
        {"flattenCollectionTypes": "x"},
        {"flattenCollectionTypes": "false"},
        {"readChangeFeed": "x"},
        {"readChangeFeed": "true"},
        {"readChangeFeed": "true", "batchId": "1"},
        {"readChangeFeed": "true", "joinSide": "left"},
        {"readChangeFeed": "true", "changeStartBatchId": "-1"},
        {"readChangeFeed": "true", "changeStartBatchId": "2", "changeEndBatchId": "1"},
        {"readChangeFeed": "true", "changeStartBatchId": "9"},
        {"readChangeFeed": "true", "changeStartBatchId": "0"},
        {"changeStartBatchId": "0"},
        {"changeEndBatchId": "0"},
        {"snapshotStartBatchId": "0"},
        {"snapshotPartitionId": "0"},
        {"snapshotStartBatchId": "-1", "snapshotPartitionId": "0"},
        {"snapshotStartBatchId": "9", "snapshotPartitionId": "0"},
        {"snapshotStartBatchId": "0", "snapshotPartitionId": "-1"},
        {"unknownOption": "x"},
        {"BATCHID": "0"},
    ]
    return {json.dumps(given, sort_keys=True): read(env, **given) for given in sets}


@case
def paths(env):
    """A missing path, two paths, and folders that hold no query."""
    empty = env.work / "empty"
    empty.mkdir()
    out = {"missing-folder": read(env, path=str(env.work / "none")), "empty-folder": read(env, path=str(empty))}
    out["empty-folder-stays-empty"] = not any(empty.iterdir())
    for name in ("statestore", "state-metadata"):
        loads = {
            "no-path": lambda name=name: env.spark.read.format(name).load(),
            "two-paths": lambda name=name: env.spark.read.format(name).load([str(empty), env.ckpt]),
            "schema-given": lambda name=name: env.spark.read.format(name).schema("a INT").load(str(empty)),
        }
        for what, load in loads.items():
            try:
                out[f"{name}-{what}"] = {"schema": field_list(load().schema)}
            except Exception as exc:
                out[f"{name}-{what}"] = error_of(exc, str(env.work))
        out[f"{name}-format-in-capitals"] = read(env, name.upper(), path=str(empty))
    out["metadata-missing-folder"] = read(env, "state-metadata", path=str(env.work / "none"))
    out["metadata-empty-folder"] = read(env, "state-metadata", path=str(empty))
    return out


@case
def retention(env):
    """Two batches are kept of five: the newest, a kept one and a removed one."""
    env.spark.conf.set("spark.sql.streaming.minBatchesToRetain", "2")
    try:
        feed(env, "key", [[[k, 20 + i]] for i, k in enumerate("abcde")])
    finally:
        env.spark.conf.unset("spark.sql.streaming.minBatchesToRetain")
    out: dict = {f"batch-{i}": read(env, batchId=i) for i in range(5)}
    out["metadata"] = read(env, "state-metadata")
    out["commits"] = sorted(p.name for p in pathlib.Path(env.ckpt, "commits").iterdir() if p.name.isdigit())
    return out


@case
def columns_and_filters(env):
    """A projection without the key, a filter on a key field and on the partition, and a count."""
    feed(env, "within_key")
    frame = env.spark.read.format("statestore").load(env.ckpt)
    return {
        "expiry": sorted(r[0] for r in frame.select("value.expiresAtMicros").collect()),
        "one-key": [json.loads(r) for r in frame.where("key.k = 'c'").select("key", "value").toJSON().collect()],
        "count": frame.count(),
        "no-partition-9": frame.where("partition_id = 9").count(),
    }


@case
def metadata_options(env):
    """What `state-metadata` makes of its options, and a query over it."""
    feed(env, "two")
    sets = [{"batchId": b} for b in ("0", "2", "99", "-1", "x", "", "+1", " 1 ")]
    sets += [{"BATCHID": "x"}, {"unknownOption": "x"}, {"operatorId": "x"}]
    out: dict = {json.dumps(given, sort_keys=True): read(env, "state-metadata", **given) for given in sets}
    frame = env.spark.read.format("state-metadata").load(env.ckpt)
    out["one-operator"] = [r[0] for r in frame.where("operatorId = 1").select("operatorName").collect()]
    out["count"] = frame.count()
    empty = env.work / "empty"
    empty.mkdir()
    for what, load in {
        "no-path": lambda reader: reader.load(),
        "two-paths": lambda reader: reader.load([str(empty), env.ckpt]),
    }.items():
        try:
            out[f"collect-{what}"] = len(load(env.spark.read.format("state-metadata")).collect())
        except Exception as exc:
            out[f"collect-{what}"] = error_of(exc, str(env.work))
    return out


def operator_case(name: str):
    def run(env):
        feed(env, name, queries=OPERATORS)
        return read(env, "state-metadata", extra=["_numColsPrefixKey"])

    run.__name__ = "metadata_" + name.replace("-", "_")
    run.__doc__ = f"The metadata of the query `{name}`."
    return run


for name in OPERATORS:
    case(operator_case(name))


if __name__ == "__main__":
    main("state-reader", CASES)

# SPDX-License-Identifier: Apache-2.0
"""Capture Spark `StreamingQueryProgress` JSON and listener event goldens (0.4 row F-4) from a real Spark run.

Output: tests/spark-golden/streaming/progress/spark-<ver>.json. Usage (local mode, in the Spark image):
  docker run --rm --network none --user "$(id -u):$(id -g)" -v /etc/passwd:/etc/passwd:ro -e HOME=/tmp \\
      -e SPARK_LOCAL_IP=127.0.0.1 -v "$PWD/tests:/w/tests" -w /w/tests/scripts apache/spark:4.2.0 \\
      /opt/spark/bin/spark-submit gen_streaming_progress_goldens.py --version 4.2.0

Ids, clock readings, rates, sizes and durations differ per run: each is recorded as its JSON type (`<long>`,
`<double>`, `<string>`), so a golden fixes which fields exist, their order and every value that the data decides.
"""

from __future__ import annotations

import json
import re
import time

from streaming_golden_lib import error_of, main

CASES: dict = {}

# Fields whose value differs from run to run.
VOLATILE = {"id", "runId", "timestamp", "batchDuration", "inputRowsPerSecond", "processedRowsPerSecond"}
VOLATILE |= {"memoryUsedBytes", "allUpdatesTimeMs", "allRemovalsTimeMs", "commitTimeMs"}
# Objects whose keys are fixed but whose values differ from run to run.
VOLATILE_MAPS = {"durationMs", "customMetrics"}
JVM_HASH = re.compile(r"@[0-9a-f]{4,16}\b")


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def type_of(value) -> str:
    if isinstance(value, bool):
        return "<bool>"
    if isinstance(value, int):
        return "<long>"
    if isinstance(value, float):
        return "<double>"
    return "<string>" if isinstance(value, str) else "<other>"


def mask(value, work: str, volatile: bool = False):
    """`value` with run-dependent parts replaced. Objects become lists of pairs, which keeps their field order."""
    if isinstance(value, dict):
        return [[k, mask(v, work, volatile or k in VOLATILE or k in VOLATILE_MAPS)] for k, v in value.items()]
    if isinstance(value, list):
        return [mask(v, work, volatile) for v in value]
    if volatile and value is not None:
        return type_of(value)
    if isinstance(value, str):
        return JVM_HASH.sub("@<hash>", value.replace(work, "<dir>"))
    return value


def recorder(work: str, events: list, fail_on_progress: bool = False):
    """A listener that appends each event to `events`."""
    from pyspark.sql.streaming import StreamingQueryListener

    class Recorder(StreamingQueryListener):
        def onQueryStarted(self, event):
            events.append({"event": "started", "name": event.name})

        def onQueryProgress(self, event):
            if fail_on_progress:
                raise RuntimeError("listener failure")
            events.append({"event": "progress", "progress": mask(json.loads(event.progress.json), work)})

        def onQueryIdle(self, event):
            events.append({"event": "idle"})

        def onQueryTerminated(self, event):
            error = event.exception
            events.append(
                {
                    "event": "terminated",
                    "errorClassOnException": event.errorClassOnException,
                    "exception": None if error is None else "<string>",
                }
            )

    return Recorder()


def wait_for(events: list, kind: str, seconds: float = 60.0) -> None:
    """Listener events arrive on their own thread, after the query has moved on."""
    deadline = time.monotonic() + seconds
    while not any(e["event"] == kind for e in events):
        if time.monotonic() > deadline:
            raise TimeoutError(f"no {kind} event in {seconds} s")
        time.sleep(0.05)


def listen(env, df, mode: str = "append", trigger=None, until: str | None = None, extra=()) -> dict:
    """Runs `df` into the `noop` sink and returns the listener events. Consecutive idle events become one."""
    work = str(env.work)
    events: list = []
    listeners = [*extra, recorder(work, events)]
    for listener in listeners:
        env.spark.streams.addListener(listener)
    out: dict = {}
    try:
        q = (
            df.writeStream.format("noop")
            .outputMode(mode)
            .queryName("q")
            .option("checkpointLocation", env.ckpt)
            .trigger(**(trigger or {"availableNow": True}))
            .start()
        )
        try:
            if until:
                wait_for(events, until)
                q.stop()
            else:
                q.awaitTermination()
        except Exception as exc:
            out["error_python_type"] = type(exc).__name__
        finally:
            q.stop()
        wait_for(events, "terminated")
        out["recent_progress_batch_ids"] = [p["batchId"] for p in q.recentProgress]
        last = q.lastProgress
        out["last_progress_batch_id"] = None if last is None else last["batchId"]
    finally:
        for listener in listeners:
            env.spark.streams.removeListener(listener)
    out["events"] = [e for i, e in enumerate(events) if not (e["event"] == "idle" and i and events[i - 1] == e)]
    return out


@case
def stateless_available_now(env):
    """Two files, one per batch: the four-event order and the fields of a stateless progress."""
    env.add_file([1, 2, 3])
    env.add_file([4, 5])
    return listen(env, env.stream(maxFilesPerTrigger=1))


@case
def stateful_count(env):
    """A grouped count in update mode: `stateOperators`."""
    env.add_file([1, 2, 3])
    env.add_file([4, 5])
    return listen(env, env.stream(maxFilesPerTrigger=1).groupBy("v").count(), mode="update")


@case
def event_time_window(env):
    """A windowed count with a watermark in append mode: `eventTime` and the dropped-row counters."""
    env.add_file([100, 101, 200])
    env.add_file([1, 300])
    df = env.stream(maxFilesPerTrigger=1).selectExpr("timestamp_seconds(v) AS t")
    df = df.withWatermark("t", "10 seconds").groupBy(df_window()).count()
    return listen(env, df)


def df_window():
    from pyspark.sql import functions as F

    return F.window("t", "1 minute")


@case
def observed_metrics(env):
    """`observedMetrics` of a named observation."""
    from pyspark.sql import functions as F

    env.add_file([1, 2, 3])
    df = env.stream().observe("m", F.count(F.lit(1)).alias("rows"), F.sum("v").alias("total"))
    return listen(env, df)


@case
def idle(env):
    """A processing-time trigger with no new data: the idle event."""
    env.add_file([1])
    env.spark.conf.set("spark.sql.streaming.noDataProgressEventInterval", "200")
    try:
        return listen(env, env.stream(), trigger={"processingTime": "50 milliseconds"}, until="idle")
    finally:
        env.spark.conf.unset("spark.sql.streaming.noDataProgressEventInterval")


@case
def failing_query(env):
    """A query that fails: the terminated event's exception and error class."""
    env.add_file([1])
    df = env.stream().selectExpr("raise_error('boom') AS v")
    return listen(env, df)


@case
def failing_listener(env):
    """A listener that raises on each progress: the query and the other listener are not affected."""
    env.add_file([1, 2])
    broken = recorder(str(env.work), [], fail_on_progress=True)
    return listen(env, env.stream(), extra=(broken,))


def retained(env, limit: int) -> dict:
    """The progress a query keeps after three batches with `numRecentProgressUpdates` = `limit`."""
    for v in (1, 2, 3):
        env.add_file([v])
    env.spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", str(limit))
    try:
        out = listen(env, env.stream(maxFilesPerTrigger=1))
    finally:
        env.spark.conf.unset("spark.sql.streaming.numRecentProgressUpdates")
    del out["events"]
    return out


@case
def recent_progress_limit_one(env):
    """`spark.sql.streaming.numRecentProgressUpdates` = 1 over three batches."""
    return retained(env, 1)


@case
def recent_progress_limit_two(env):
    """`spark.sql.streaming.numRecentProgressUpdates` = 2 over three batches."""
    return retained(env, 2)


@case
def progress_of_a_new_query(env):
    """`lastProgress` and `recentProgress` before the first batch."""
    try:
        q = (
            env.stream()
            .writeStream.format("noop")
            .option("checkpointLocation", env.ckpt)
            .trigger(processingTime="1 hour")
            .start()
        )
        try:
            return {"last_progress": q.lastProgress, "recent_progress": q.recentProgress}
        finally:
            q.stop()
    except Exception as exc:
        return error_of(exc, str(env.work))


if __name__ == "__main__":
    main("progress", CASES)

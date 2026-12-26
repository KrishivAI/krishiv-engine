# SPDX-License-Identifier: Apache-2.0
# /// script
# requires-python = ">=3.11"
# ///
"""GOLD-S: streaming progress JSON and `StreamingQueryListener` events (release-plan row stream-progress-sources).

Usage, once per profile (JDK 17; Python 3.12; 3.5 also needs `--with setuptools`):
    env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
        tests/scripts/gen_streaming_progress_goldens.py --version 4.2.0

Ids, temp paths, timestamps, durations, rates and memory sizes change between runs, so they are replaced by
placeholders. The keys stay, because which keys a progress has is part of what these files record.
"""

from __future__ import annotations

import json
import re
import threading
import time

from streaming_golden_lib import main, scrub

VOLATILE = {
    "timestamp": "<timestamp>",
    "batchDuration": "<ms>",
    "inputRowsPerSecond": "<rate>",
    "processedRowsPerSecond": "<rate>",
    "allUpdatesTimeMs": "<ms>",
    "allRemovalsTimeMs": "<ms>",
    "commitTimeMs": "<ms>",
    "memoryUsedBytes": "<bytes>",
}
# Maps whose keys are recorded and whose values are not.
VOLATILE_MAPS = {"durationMs": "<ms>", "customMetrics": "<metric>"}
EVENT_FIELDS = ("id", "runId", "name", "timestamp", "exception", "errorClassOnException", "jobTags")


def normalize(value):
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            if key in VOLATILE:
                out[key] = VOLATILE[key]
            elif key in VOLATILE_MAPS:
                out[key] = {k: VOLATILE_MAPS[key] for k in item}
            else:
                out[key] = normalize(item)
        return out
    if isinstance(value, list):
        return [normalize(item) for item in value]
    return value


def clean(value, env):
    if isinstance(value, list):
        return [clean(item, env) for item in value]
    if isinstance(value, dict):
        return {k: clean(v, env) for k, v in value.items()}
    value = scrub(value, str(env.work))
    if isinstance(value, str):
        # Spark 4.0 names the noop table by its JVM object, whose hash differs per run.
        return re.sub(r"\$@[0-9a-f]+", "$@<hash>", value)
    return value


def progress_json(progress, env):
    """A progress as `progress.json` gives it, key order kept.

    PySpark 3.5 returns the progress as that JSON already parsed, a dict.
    """
    raw = json.loads(progress.json) if hasattr(progress, "json") else progress
    return clean(normalize(raw), env)


def listener(events: list, env, fail: bool = False):
    from pyspark.sql.streaming import StreamingQueryListener

    terminated = threading.Event()

    def record(kind: str, event) -> None:
        entry: dict = {"event": kind}
        if kind == "QueryProgressEvent":
            entry["batchId"] = event.progress.batchId
            entry["numInputRows"] = event.progress.numInputRows
        else:
            for field in EVENT_FIELDS:
                if not hasattr(event, field):
                    continue
                value = getattr(event, field)
                if field == "timestamp":
                    value = "<timestamp>"
                elif field == "jobTags":
                    value = sorted(value)
                elif field in ("id", "runId"):
                    value = str(value)
                elif field == "exception" and value is not None:
                    value = value.splitlines()[0]
                entry[field] = value
        events.append(clean(entry, env))
        if fail and kind != "QueryTerminatedEvent":
            raise RuntimeError(f"listener fails in {kind}")

    class Recorder(StreamingQueryListener):
        def onQueryStarted(self, event):
            record("QueryStartedEvent", event)

        def onQueryProgress(self, event):
            record("QueryProgressEvent", event)

        def onQueryIdle(self, event):
            record("QueryIdleEvent", event)

        def onQueryTerminated(self, event):
            try:
                record("QueryTerminatedEvent", event)
            finally:
                terminated.set()

    return Recorder(), terminated


def two_batches(env):
    env.add_file([1, 2, 3])
    env.add_file([4, 5])
    return env.stream(maxFilesPerTrigger=1)


def run_to_end(env, writer):
    q = writer.option("checkpointLocation", env.ckpt).trigger(availableNow=True).start()
    q.awaitTermination()
    return q


def recent(env, q) -> dict:
    progresses = [progress_json(p, env) for p in q.recentProgress]
    return {"recentProgress": progresses, "lastProgress_is_last": progress_json(q.lastProgress, env) == progresses[-1]}


def progress_noop(env):
    """Every key of the progress of a file source into the noop sink, two batches."""
    q = run_to_end(env, two_batches(env).writeStream.format("noop").queryName("named"))
    return recent(env, q)


def progress_foreach_batch(env):
    """Source and sink descriptions and row counts with `foreachBatch`."""
    q = run_to_end(env, two_batches(env).writeStream.foreachBatch(lambda df, i: df.collect()))
    return recent(env, q)


def progress_memory_aggregate(env):
    """An aggregation in complete mode into the memory sink: `stateOperators` and the sink's row count."""
    df = two_batches(env).groupBy("v").count()
    q = run_to_end(env, df.writeStream.format("memory").queryName("agg").outputMode("complete"))
    return recent(env, q)


def progress_before_first_batch(env):
    """`lastProgress` and `recentProgress` of a query that has not run a batch yet."""
    q = env.stream().writeStream.format("noop").option("checkpointLocation", env.ckpt)
    q = q.trigger(processingTime="1 hour").start()
    time.sleep(2)
    out = {
        "lastProgress": None if q.lastProgress is None else progress_json(q.lastProgress, env),
        "recentProgress": [progress_json(p, env) for p in q.recentProgress],
    }
    q.stop()
    return out


def listen(env, run, fail: bool = False) -> dict:
    events: list = []
    lst, terminated = listener(events, env, fail)
    env.spark.streams.addListener(lst)
    try:
        out = run()
        out["terminated_delivered"] = terminated.wait(30)
    finally:
        env.spark.streams.removeListener(lst)
    out["events"] = list(events)
    return out


def events_available_now(env):
    """Order and fields of the listener events of a named two-batch run that ends by itself."""

    def run():
        run_to_end(env, two_batches(env).writeStream.format("noop").queryName("named"))
        return {}

    return listen(env, run)


def events_idle_then_stop(env):
    """A processing-time query with one file: the events up to the first idle event, then `stop()`."""
    env.spark.conf.set("spark.sql.streaming.noDataProgressEventInterval", "200ms")
    env.add_file([1])
    events: list = []
    lst, terminated = listener(events, env)
    env.spark.streams.addListener(lst)
    try:
        writer = env.stream().writeStream.format("noop").option("checkpointLocation", env.ckpt)
        q = writer.trigger(processingTime="50 milliseconds").start()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not any(e["event"] == "QueryIdleEvent" for e in events):
            time.sleep(0.05)
        q.stop()
        delivered = terminated.wait(30)
    finally:
        env.spark.streams.removeListener(lst)
        env.spark.conf.unset("spark.sql.streaming.noDataProgressEventInterval")
    # How many idle events arrive before `stop()` takes effect depends on timing.
    kept = [e for i, e in enumerate(events) if i == 0 or e != events[i - 1]]
    return {"events": kept, "terminated_delivered": delivered}


def events_failed_query(env):
    """The events of a query whose batch function raises."""

    def boom(df, batch_id):
        raise ValueError("boom")

    def run():
        try:
            run_to_end(env, two_batches(env).writeStream.foreachBatch(boom))
        except Exception as exc:
            return {"awaitTermination": type(exc).__name__}
        return {"awaitTermination": "returned"}

    return listen(env, run)


def events_throwing_listener(env):
    """A listener that raises in started and progress: the query's outcome and what the listener still receives."""

    def run():
        rows: list = []
        q = run_to_end(
            env, two_batches(env).writeStream.foreachBatch(lambda df, i: rows.extend(r[0] for r in df.collect()))
        )
        return {"rows": sorted(rows), "query_exception": None if q.exception() is None else str(q.exception())}

    return listen(env, run, fail=True)


CASES = {
    "progress-noop": progress_noop,
    "progress-foreach-batch": progress_foreach_batch,
    "progress-memory-aggregate": progress_memory_aggregate,
    "progress-before-first-batch": progress_before_first_batch,
    "events-available-now": events_available_now,
    "events-idle-then-stop": events_idle_then_stop,
    "events-failed-query": events_failed_query,
    "events-throwing-listener": events_throwing_listener,
}

if __name__ == "__main__":
    main("progress", CASES)

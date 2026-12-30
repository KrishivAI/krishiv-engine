# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming error goldens (GOLD-S, 0.4 row S17) from a real Spark run.

Output: tests/spark-golden/streaming/errors/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_errors_goldens.py --version 4.2.0
"""

from __future__ import annotations

from streaming_golden_lib import main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def start(env, fmt="noop", mode="append", df=None, options=None, **trigger):
    w = (env.stream() if df is None else df).writeStream.format(fmt).outputMode(mode)
    w = w.options(**(options or {}))
    if trigger:
        w = w.trigger(**trigger)
    q = w.start(str(env.work / "out")) if fmt in ("parquet", "json") else w.start()
    try:
        # Every case here uses availableNow or fails: wait for the end, so a slow host cannot record "started".
        if not q.awaitTermination(120):
            # SystemExit: `main` records any Exception as what Spark did, and a slow host is not an observation.
            raise SystemExit("the query did not terminate within 120 s; not an observation")
        if q.exception() is not None:
            raise q.exception()
    finally:
        q.stop()
    return {"kind": "started"}


@case
def trigger_two_kinds(env):
    """Two trigger kinds in one call."""
    return start(env, once=True, availableNow=True)


@case
def trigger_processing_time_negative(env):
    """A negative processing-time interval."""
    return start(env, processingTime="-1 seconds")


@case
def trigger_processing_time_unparsable(env):
    """A processing-time interval that is not an interval."""
    return start(env, processingTime="abc")


@case
def trigger_processing_time_month(env):
    """A processing-time interval with a month part."""
    return start(env, processingTime="1 month")


@case
def trigger_processing_time_empty(env):
    """An empty processing-time interval."""
    return start(env, processingTime=" ")


@case
def trigger_available_now_false(env):
    """availableNow=False."""
    return start(env, availableNow=False)


@case
def trigger_once_false(env):
    """once=False."""
    return start(env, once=False)


@case
def trigger_continuous_file_source(env):
    """A continuous trigger over the file source."""
    return start(env, continuous="1 second")


@case
def parquet_sink_without_checkpoint(env):
    """A file sink with no checkpointLocation and no default location."""
    env.add_file([1])
    return start(env, fmt="parquet", availableNow=True)


@case
def parquet_sink_update(env):
    """A file sink in update mode."""
    return start(env, fmt="parquet", mode="update", options={"checkpointLocation": env.ckpt}, availableNow=True)


@case
def parquet_sink_complete_aggregate(env):
    """A file sink in complete mode over an aggregation."""
    df = env.stream().groupBy("v").count()
    return start(
        env, fmt="parquet", mode="complete", df=df, options={"checkpointLocation": env.ckpt}, availableNow=True
    )


@case
def memory_sink_without_query_name(env):
    """The memory sink with no queryName."""
    return start(env, fmt="memory", availableNow=True)


@case
def output_mode_unknown(env):
    """An output mode name Spark does not know."""
    return start(env, mode="foo", availableNow=True)


@case
def sink_format_unknown(env):
    """A sink format that does not exist."""
    return start(env, fmt="no_such_format", availableNow=True)


@case
def file_source_without_schema(env):
    """A JSON stream with no schema and schema inference off."""
    env.add_file([1])
    _ = env.spark.readStream.json(str(env.input)).schema
    return {"kind": "ok"}


def max_files(env, value):
    env.add_file([1])
    return start(env, df=env.stream(maxFilesPerTrigger=value), availableNow=True)


@case
def max_files_per_trigger_zero(env):
    """maxFilesPerTrigger = 0."""
    return max_files(env, "0")


@case
def max_files_per_trigger_negative(env):
    """maxFilesPerTrigger = -1."""
    return max_files(env, "-1")


@case
def max_files_per_trigger_text(env):
    """maxFilesPerTrigger = abc."""
    return max_files(env, "abc")


@case
def write_stream_on_batch(env):
    """writeStream on a batch DataFrame."""
    return start(env, df=env.spark.range(1))


@case
def batch_write_on_stream(env):
    """A batch write of a streaming DataFrame."""
    env.stream().write.format("noop").mode("append").save()
    return {"kind": "ok"}


@case
def collect_on_stream(env):
    """collect() on a streaming DataFrame that was never started."""
    env.stream().collect()
    return {"kind": "ok"}


@case
def duplicate_active_query_name(env):
    """A second query with the name of a query that is still active."""

    def writer():
        return env.stream().writeStream.format("memory").queryName("dup").trigger(processingTime="1 hour")

    first = writer().start()
    try:
        writer().start().stop()
        return {"kind": "started"}
    finally:
        first.stop()


if __name__ == "__main__":
    main("errors", CASES)

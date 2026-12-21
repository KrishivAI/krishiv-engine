# SPDX-License-Identifier: Apache-2.0
"""Capture Spark rate / rate-micro-batch source goldens (0.4 row S10b, P4-T022) from a real Spark run.

Output: tests/spark-golden/streaming/rate/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_rate_goldens.py --version 4.2.0
"""

from __future__ import annotations

import time

from streaming_golden_lib import error_of, main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def take(env, batches: int, fmt: str = "rate-micro-batch", **options) -> dict:
    """The first `batches` batches of the source, as (timestamp in ms, value) rows, or the error."""
    calls: list = []
    out: dict = {}
    q = None

    def fn(batch, batch_id):
        if len(calls) < batches:
            rows = batch.selectExpr("unix_millis(timestamp) AS t", "value").collect()
            calls.append({"batchId": batch_id, "rows": sorted([r.t, r.value] for r in rows)})

    try:
        reader = env.spark.readStream.format(fmt)
        for k, v in options.items():
            reader = reader.option(k, v)
        df = reader.load()
        out["schema"] = df.schema.simpleString()
        q = (
            df.writeStream.foreachBatch(fn)
            .option("checkpointLocation", str(env.work / "ck"))
            .trigger(processingTime="0 seconds")
            .start()
        )
        deadline = time.time() + 60
        while len(calls) < batches and q.isActive and time.time() < deadline:
            time.sleep(0.05)
        if not q.isActive and q.exception() is not None:
            raise q.exception()
        if len(calls) < batches:
            raise TimeoutError(f"{len(calls)} of {batches} batches in 60 s")
        out["calls"] = calls
    except Exception as exc:
        out["error"] = error_of(exc, str(env.work))
    finally:
        if q is not None and q.isActive:
            q.stop()
    return out


@case
def micro_batch_defaults(env):
    """rowsPerBatch = 3, every other option at its default."""
    return take(env, 3, rowsPerBatch="3", numPartitions="1")


@case
def micro_batch_start_and_advance(env):
    """A start timestamp and a 250 ms advance per batch."""
    return take(env, 3, rowsPerBatch="4", numPartitions="1", startTimestamp="5000", advanceMillisPerBatch="250")


@case
def micro_batch_partitions(env):
    """Five rows per batch over two partitions."""
    return take(env, 2, rowsPerBatch="5", numPartitions="2")


@case
def micro_batch_missing_rows_per_batch(env):
    """rate-micro-batch with no rowsPerBatch."""
    return take(env, 1)


@case
def micro_batch_rows_per_batch_zero(env):
    """rowsPerBatch = 0."""
    return take(env, 1, rowsPerBatch="0")


@case
def micro_batch_partitions_zero(env):
    """numPartitions = 0."""
    return take(env, 1, rowsPerBatch="1", numPartitions="0")


@case
def micro_batch_advance_zero(env):
    """advanceMillisPerBatch = 0."""
    return take(env, 1, rowsPerBatch="1", advanceMillisPerBatch="0")


@case
def micro_batch_start_negative(env):
    """startTimestamp = -1."""
    return take(env, 1, rowsPerBatch="1", startTimestamp="-1")


@case
def rate_rows_per_second_zero(env):
    """rate with rowsPerSecond = 0."""
    return take(env, 1, "rate", rowsPerSecond="0")


@case
def rate_rows_per_second_text(env):
    """rate with rowsPerSecond = abc."""
    return take(env, 1, "rate", rowsPerSecond="abc")


@case
def rate_partitions_zero(env):
    """rate with numPartitions = 0."""
    return take(env, 1, "rate", numPartitions="0")


@case
def rate_ramp_up_text(env):
    """rate with rampUpTime = abc."""
    return take(env, 1, "rate", rampUpTime="abc")


@case
def rate_user_schema(env):
    """rate with a user-specified schema."""
    out: dict = {}
    try:
        df = env.spark.readStream.format("rate").schema("a INT").load()
        out["schema"] = df.schema.simpleString()
    except Exception as exc:
        out["error"] = error_of(exc, str(env.work))
    return out


if __name__ == "__main__":
    main("rate", CASES)

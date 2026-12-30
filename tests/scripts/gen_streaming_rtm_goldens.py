# SPDX-License-Identifier: Apache-2.0
"""Capture what Spark's Real-Time Mode runs and rejects (GOLD-S, 0.4 row S17, P4-T009) from a real Spark run.

Output: tests/spark-golden/streaming/rtm/spark-<ver>.json. Real-Time Mode reads from Kafka, so a broker is needed at
KRISHIV_GOLD_KAFKA (default 127.0.0.1:19592; a throwaway `docker run --rm --network host apache/kafka:4.1.0` with its
listener on that port is enough) and Spark downloads its Kafka connector on first use. Usage:
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_rtm_goldens.py --version 4.2.0

A case is `ran` when the query completes its first epoch, otherwise the error it ended with; `cause` is the innermost
`STREAMING_*` condition. JVM `transformWithState` needs a compiled processor and is not captured here.
"""

from __future__ import annotations

import os
import re
import time

from streaming_golden_lib import error_of, main

BOOTSTRAP = os.environ.get("KRISHIV_GOLD_KAFKA", "127.0.0.1:19592")
CASES: dict = {}


def kafka(env, name: str):
    topic = f"gold-s-rtm-{name}"
    env.spark.createDataFrame([("k", "v")], "key STRING, value STRING").write.format("kafka").option(
        "kafka.bootstrap.servers", BOOTSTRAP
    ).option("topic", topic).save()
    return (
        env.spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .load()
        .selectExpr("CAST(key AS STRING) k", "CAST(value AS STRING) v", "timestamp AS ts")
    )


def observe(env, df, mode="update", sink=None) -> dict:
    writer = df.writeStream.outputMode(mode).option("checkpointLocation", env.ckpt)
    writer = sink(writer) if sink else writer.format("console")
    q = None
    error = None
    try:
        q = writer.trigger(realTime="5 seconds").start()
        deadline = time.monotonic() + 90
        while q.isActive and not q.recentProgress:
            if time.monotonic() > deadline:
                raise SystemExit("neither an epoch nor an error within 90 s; not an observation")
            time.sleep(0.2)
        error = q.exception()
    except Exception as exc:
        error = exc
    finally:
        if q is not None:
            q.stop()
    if error is None:
        return {"kind": "ran"}
    out = error_of(error, str(env.work))
    causes = re.findall(r"\[(STREAMING_[A-Z_.]+)\]", str(error))
    out["cause"] = causes[-1] if causes else out["condition"]
    return out


def case(name: str, what: str, mode="update", sink=None):
    def register(shape):
        def run(env):
            return observe(env, shape(env, kafka(env, name)), mode, sink)

        run.__doc__ = what
        CASES[name] = run
        return shape

    return register


def windowed(df, window):
    from pyspark.sql import functions as F

    return df.withWatermark("ts", "10 seconds").groupBy(window(F)).count()


def static(env):
    return env.spark.createDataFrame([("k", 1)], "k STRING, n INT")


case("select", "A projection of a Kafka stream.")(lambda env, d: d.select("v"))
case("filter-project", "A filter and a computed column.")(
    lambda env, d: d.where("v IS NOT NULL").selectExpr("upper(v)")
)
case("union", "The union of a Kafka stream with itself.")(lambda env, d: d.union(d))
case("stream-static-join", "An inner broadcast join with a static table.")(
    lambda env, d: d.join(static(env).hint("broadcast"), "k")
)
case("aggregation", "A grouped count without a window.")(lambda env, d: d.groupBy("k").count())
case("window-aggregation", "A tumbling-window count with a watermark.")(
    lambda env, d: windowed(d, lambda F: F.window("ts", "10 seconds"))
)
case("session-window", "A session-window count with a watermark, by key.")(
    lambda env, d: d.withWatermark("ts", "10 seconds").groupBy("k", _session()).count()
)
case("drop-duplicates", "dropDuplicates on the key.")(lambda env, d: d.dropDuplicates(["k"]))
case("stream-stream-join", "An inner join of two Kafka streams on the key.")(
    lambda env, d: d.join(kafka(env, "stream-stream-join-right").withColumnRenamed("v", "v2").drop("ts"), "k")
)
case("output-append", "A projection in append mode.", mode="append")(lambda env, d: d.select("v"))
case("output-complete", "A grouped count in complete mode.", mode="complete")(lambda env, d: d.groupBy("k").count())
case("sink-foreach-batch", "A projection into foreachBatch.", sink=lambda w: w.foreachBatch(lambda _b, _i: None))(
    lambda env, d: d.select("v")
)
case("sink-memory", "A projection into the memory sink.", sink=lambda w: w.format("memory").queryName("rtm_mem"))(
    lambda env, d: d.select("v")
)


def _session():
    from pyspark.sql import functions as F

    return F.session_window("ts", "10 seconds")


def source_rate(env):
    """The rate source."""
    return observe(env, env.spark.readStream.format("rate").load())


def source_file(env):
    """The JSON file source."""
    env.add_file([1])
    return observe(env, env.stream())


CASES["source-rate"] = source_rate
CASES["source-file"] = source_file


if __name__ == "__main__":
    main(
        "rtm",
        CASES,
        conf=lambda v: {"spark.jars.packages": f"org.apache.spark:spark-sql-kafka-0-10_2.13:{v}"},
        master="local[8]",
    )

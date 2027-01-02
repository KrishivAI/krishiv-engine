# SPDX-License-Identifier: Apache-2.0
"""The client side of ``kafka-smoke.sh``: streaming queries over the topic ``smoke``.

``kafka_smoke.py read`` expects the numbers 1 to 100 and copies them to the topic ``smoke-copy``,
``kafka_smoke.py refused`` expects a refusal by the server's egress policy. ``SMOKE_REMOTE`` names
a Spark Connect server; without it the session is the embedded one of the installed ``krishiv`` wheel.
"""

from __future__ import annotations

import os
import sys
import tempfile
from typing import Any


def session() -> Any:
    """The session under test."""
    remote = os.environ.get("SMOKE_REMOTE")
    if remote:
        from pyspark.sql import SparkSession

        return SparkSession.builder.remote(remote).getOrCreate()
    from krishiv.sql import SparkSession as Embedded

    return Embedded.builder.getOrCreate()


def finish(query: Any) -> None:
    """Waits for the end of the topic."""
    if not query.awaitTermination(120):
        query.stop()
        raise SystemExit("the query did not reach the end of the topic in 120 s")
    failure = query.exception()
    if failure is not None:
        raise failure


def records(spark: Any, topic: str) -> Any:
    """The records of ``topic`` from its start, as a stream."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["SMOKE_BROKER"])
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset")
    )


def read(spark: Any, topic: str, table: str) -> None:
    """Runs a query to the end of ``topic``, into the memory table ``table``."""
    writer = records(spark, topic).writeStream.format("memory").queryName(table)
    finish(writer.trigger(availableNow=True).start())


def write(spark: Any, topic: str) -> None:
    """Copies the values of ``smoke`` into ``topic``."""
    with tempfile.TemporaryDirectory() as checkpoint:
        finish(
            records(spark, "smoke")
            .select("value")
            .writeStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["SMOKE_BROKER"])
            .option("topic", topic)
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )


def check(spark: Any, topic: str, table: str) -> None:
    """Reads ``topic`` and expects the numbers 1 to 100."""
    read(spark, topic, table)
    rows = spark.sql(f"SELECT value, topic FROM {table}").collect()
    assert sorted(int(row.value) for row in rows) == list(range(1, 101)), rows
    assert {row.topic for row in rows} == {topic}, rows


def main() -> None:
    """Runs the check named on the command line."""
    spark = session()
    if sys.argv[1] == "refused":
        try:
            read(spark, "smoke", "smoke_rows")
        except Exception as error:  # the class depends on the client's release
            assert "egress policy" in str(error), error
            print("kafka-smoke: a broker on a private address is refused")
            return
        raise SystemExit("the egress policy did not refuse a broker on a private address")
    check(spark, "smoke", "smoke_rows")
    print("kafka-smoke: 100 records read")
    write(spark, "smoke-copy")
    check(spark, "smoke-copy", "smoke_copy_rows")
    print("kafka-smoke: 100 records written")


if __name__ == "__main__":
    main()

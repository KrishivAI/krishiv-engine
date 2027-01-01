# SPDX-License-Identifier: Apache-2.0
"""The client side of ``kafka-smoke.sh``: one streaming query over the topic ``smoke``.

``kafka_smoke.py read`` expects the numbers 1 to 100, ``kafka_smoke.py refused`` a refusal by the
server's egress policy. ``SMOKE_REMOTE`` names a Spark Connect server; without it the session is
the embedded one of the installed ``krishiv`` wheel.
"""

from __future__ import annotations

import os
import sys
from typing import Any


def session() -> Any:
    """The session under test."""
    remote = os.environ.get("SMOKE_REMOTE")
    if remote:
        from pyspark.sql import SparkSession

        return SparkSession.builder.remote(remote).getOrCreate()
    from krishiv.sql import SparkSession as Embedded

    return Embedded.builder.getOrCreate()


def read(spark: Any) -> None:
    """Runs the query to the end of the topic, into the memory table ``smoke_rows``."""
    query = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["SMOKE_BROKER"])
        .option("subscribe", "smoke")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset")
        .writeStream.format("memory")
        .queryName("smoke_rows")
        .trigger(availableNow=True)
        .start()
    )
    if not query.awaitTermination(120):
        query.stop()
        raise SystemExit("the query did not reach the end of the topic in 120 s")
    failure = query.exception()
    if failure is not None:
        raise failure


def main() -> None:
    """Runs the check named on the command line."""
    spark = session()
    if sys.argv[1] == "refused":
        try:
            read(spark)
        except Exception as error:  # the class depends on the client's release
            assert "egress policy" in str(error), error
            print("kafka-smoke: a broker on a private address is refused")
            return
        raise SystemExit("the egress policy did not refuse a broker on a private address")
    read(spark)
    rows = spark.sql("SELECT value, topic FROM smoke_rows").collect()
    assert sorted(int(row.value) for row in rows) == list(range(1, 101)), rows
    assert {row.topic for row in rows} == {"smoke"}, rows
    print("kafka-smoke: 100 records read")


if __name__ == "__main__":
    main()

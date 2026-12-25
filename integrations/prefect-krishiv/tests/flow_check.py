# SPDX-License-Identifier: Apache-2.0
"""Saves and loads the blocks under Prefect's test harness and runs flows against the server of ``run.sh``."""

import asyncio
import os
from typing import cast

from prefect import flow
from prefect.testing.utilities import prefect_test_harness

from prefect_krishiv import KrishivConnector, KrishivCredentials, krishiv_spark_task


def saved() -> KrishivConnector:
    # ``load`` is typed for both sync and async callers.
    return cast("KrishivConnector", KrishivConnector.load("check"))


def total_of(spark, table: str) -> int:
    return spark.table(table).selectExpr("sum(id) AS s").collect()[0]["s"]


@flow
def load_orders() -> int:
    server = saved()
    server.query("CREATE DATABASE IF NOT EXISTS prefect_check")
    server.query("CREATE TABLE prefect_check.orders (id INT, region STRING) USING parquet")
    server.query("INSERT INTO prefect_check.orders VALUES (1, 'north'), (2, 'north'), (3, 'south')")
    in_database = KrishivConnector(credentials=server.credentials, database="prefect_check")
    return krishiv_spark_task(in_database, total_of, "orders")


@flow
async def read_orders() -> None:
    server = await KrishivConnector.aload("check")
    counted = await server.fetch_all(
        "SELECT region, count(*) FROM prefect_check.orders WHERE id >= ? GROUP BY region ORDER BY region", [1]
    )
    assert counted == [("north", 2), ("south", 1)], counted
    assert await server.fetch_one("SELECT id FROM prefect_check.orders WHERE id > 9") == ()
    assert await server.fetch_many("SELECT id FROM prefect_check.orders ORDER BY id", size=2) == [(1,), (2,)]
    await server.execute_many("INSERT INTO prefect_check.orders VALUES (?, ?)", [[4, "west"], [5, "west"]])
    assert await server.fetch_one("SELECT count(*) FROM prefect_check.orders") == (5,)


@flow
def broken() -> None:
    saved().query("SELECT * FROM prefect_check.no_such_table")


def check() -> None:
    with prefect_test_harness(server_startup_timeout=120):
        credentials = KrishivCredentials(port=int(os.environ["KRISHIV_PORT"]))
        credentials.save("check")
        loaded = cast("KrishivCredentials", KrishivCredentials.load("check"))
        KrishivConnector(credentials=loaded).save("check")
        assert load_orders() == 6
        asyncio.run(read_orders())
        state = broken(return_state=True)
        assert state.is_failed(), state
        print("prefect check: ok")


if __name__ == "__main__":
    check()

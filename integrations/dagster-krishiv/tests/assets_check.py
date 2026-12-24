# SPDX-License-Identifier: Apache-2.0
"""Two dependent assets and one that uses PySpark, materialized against the server of ``run.sh``."""

import os

from dagster import AssetExecutionContext, MaterializeResult, asset, materialize

from dagster_krishiv import KrishivResource


@asset
def orders(krishiv: KrishivResource) -> None:
    krishiv.execute("CREATE DATABASE IF NOT EXISTS dagster_check")
    krishiv.execute("CREATE TABLE dagster_check.orders (id INT, region STRING) USING parquet")
    krishiv.execute("INSERT INTO dagster_check.orders VALUES (1, 'north'), (2, 'north'), (3, 'south')")


@asset(deps=[orders])
def regions(context: AssetExecutionContext, krishiv: KrishivResource) -> MaterializeResult:
    counted = krishiv.execute(
        "SELECT region, count(*) AS n FROM dagster_check.orders WHERE id >= ? GROUP BY region ORDER BY region", [1]
    )
    assert counted.to_pylist() == [{"region": "north", "n": 2}, {"region": "south", "n": 1}], counted
    return MaterializeResult(metadata={"rows": counted.num_rows})


@asset(deps=[orders])
def total(krishiv: KrishivResource) -> None:
    with krishiv.spark_session() as spark:
        rows = spark.table("orders").selectExpr("sum(id) AS s").collect()
    assert rows[0]["s"] == 6, rows


def check() -> None:
    server = KrishivResource(port=int(os.environ["KRISHIV_PORT"]))
    in_database = KrishivResource(port=server.port, database="dagster_check")
    assert materialize([orders, regions], resources={"krishiv": server}).success
    assert materialize([orders, total], selection=[total], resources={"krishiv": in_database}).success
    assert in_database.execute("SELECT count(*) AS n FROM orders").to_pylist() == [{"n": 3}]
    failed = materialize([broken], resources={"krishiv": server}, raise_on_error=False)
    assert not failed.success
    errors = [
        error.to_string()
        for event in failed.all_events
        if event.is_step_failure and (error := event.step_failure_data.error) is not None
    ]
    assert any("no_such_table" in error for error in errors), errors
    print("dagster check: ok")


@asset
def broken(krishiv: KrishivResource) -> None:
    krishiv.execute("SELECT * FROM dagster_check.no_such_table")


if __name__ == "__main__":
    check()

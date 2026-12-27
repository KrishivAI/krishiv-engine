# SPDX-License-Identifier: Apache-2.0
"""The DAG that ``run.sh`` runs with ``dag.test()`` against a server."""

from datetime import datetime
from typing import Any

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG, task

from krishiv_airflow.hooks import KrishivHook
from krishiv_airflow.operators import KrishivPySparkOperator

CONN = "krishiv_default"


def double(spark: Any, table: str) -> int:
    rows = spark.table(table).selectExpr("sum(id * 2) AS s").collect()
    return rows[0]["s"]


with DAG("krishiv_check", schedule=None, start_date=datetime(2026, 1, 1), catchup=False) as dag:
    create = SQLExecuteQueryOperator(
        task_id="create",
        conn_id=CONN,
        sql=[
            "CREATE DATABASE IF NOT EXISTS airflow_check",
            "CREATE TABLE airflow_check.t (id INT, name STRING) USING parquet",
            "INSERT INTO airflow_check.t VALUES (1, 'a'), (2, 'b')",
        ],
    )
    read = SQLExecuteQueryOperator(
        task_id="read",
        conn_id=CONN,
        database="airflow_check",
        sql="SELECT id, name FROM t WHERE id >= ? ORDER BY id",
        parameters=[1],
    )
    spark = KrishivPySparkOperator(task_id="spark", python_callable=double, op_kwargs={"table": "airflow_check.t"})
    fails = SQLExecuteQueryOperator(task_id="fails", conn_id=CONN, sql="SELECT * FROM airflow_check.no_such_table")
    create >> [read, spark, fails]

    @task
    def received(rows: Any, total: Any) -> None:
        """What a downstream task gets."""
        assert [list(row) for row in rows] == [[1, "a"], [2, "b"]], rows
        assert total == 6, total

    received(read.output, spark.output)


def expect() -> None:
    run = dag.test()
    states = {t.task_id: str(t.state) for t in run.get_task_instances()}
    assert states == {
        "create": "success",
        "read": "success",
        "spark": "success",
        "received": "success",
        "fails": "failed",
    }, states
    # The sensors and checks of common-sql use this path.
    hook = KrishivHook(krishiv_conn_id=CONN)
    tested: Any = hook.test_connection()
    assert tested[0], tested
    assert list(hook.get_first("SELECT count(*) FROM airflow_check.t")) == [2]
    print("airflow check: ok")


if __name__ == "__main__":
    expect()

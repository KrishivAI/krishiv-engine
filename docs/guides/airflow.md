# Use Apache Airflow with Krishiv

`airflow-provider-krishiv` ([`integrations/airflow-provider-krishiv`](../../integrations/airflow-provider-krishiv)) lets
tasks in Apache Airflow 3 run SQL and PySpark against a [`krishiv server`](../deploy/index.md). It is Alpha and not on PyPI yet:

```sh
pip install './integrations/airflow-provider-krishiv[pyspark]'   # leave out [pyspark] for SQL only
```

SQL goes over [Arrow Flight SQL](flight-sql.md), so the server needs the `flight-sql` feature.

## The connection

Connection type `krishiv`, default id `krishiv_default`. For example, as an environment variable:

```sh
export AIRFLOW_CONN_KRISHIV_DEFAULT='{"conn_type": "krishiv", "host": "krishiv.example", "port": 15002, "password": "<token>", "extra": {"tls": true}}'
```

| Field | Meaning |
| --- | --- |
| `host`, `port` | The server's Spark Connect address. Default `localhost:15002`. |
| `password` | The server's token, if it has one. |
| `schema` | The database that unqualified names use. A SQL task may give its own (`database=`). |
| `extra.tls` | `true` to use TLS. A token is refused without it, except to this machine; a PySpark task then needs the host name `localhost`. |
| `extra.ca_certificate` | A PEM file for a private CA. SQL only: for PySpark, set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` to the file before the process opens its first gRPC channel; gRPC does not read the system's certificate store. A PySpark task also needs a connection without this field, which it refuses; keep a second connection with the PEM file for SQL tasks. |

## SQL tasks

Use the operators, sensors and checks of `common-sql`. Parameters are written `?`.

<!-- no-run: needs airflow and airflow-provider-krishiv -->
```python
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SQLExecuteQueryOperator(
    task_id="totals",
    conn_id="krishiv_default",
    database="sales",
    sql="SELECT region, sum(amount) FROM orders WHERE day >= ? GROUP BY region",
    parameters=["2026-01-01"],
)
```

## PySpark tasks

<!-- no-run: needs airflow and airflow-provider-krishiv -->
```python
from krishiv_airflow.operators import KrishivPySparkOperator


def build(spark, target):
    spark.table("sales.orders").groupBy("region").count().write.mode("overwrite").saveAsTable(target)


KrishivPySparkOperator(task_id="build", python_callable=build, op_kwargs={"target": "sales.by_region"})
```

The function runs in the Airflow task's process and the query runs on the server. What it returns goes to XCom, so
return small values. The session is stopped when the function ends.

## Limits

- Apache Airflow 3 only.
- Tasks hold a worker slot until the query ends: there are no deferrable operators.
- A SQL task reads the whole result into the worker's memory. Write large results to a table on the server instead.
- Each statement commits by itself. There is no transaction across statements, and a retried task runs its statements
  again: write them so that a second run is safe.
- Stopping a task is not guaranteed to cancel the query on the server.
- No OpenLineage events come from this provider.

CI runs a DAG of this provider against a server built from the same commit, with the Airflow version in the package's
lock file (`integrations/airflow-provider-krishiv/run.sh`).

Apache, Apache Airflow, Airflow, Apache Spark and Spark are trademarks of the Apache Software Foundation. Krishiv is not
affiliated with or endorsed by the Apache Software Foundation.

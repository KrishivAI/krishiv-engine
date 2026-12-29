# Use Prefect with Krishiv

`prefect-krishiv` ([`integrations/prefect-krishiv`](../../integrations/prefect-krishiv)) has Prefect blocks for a
[`krishiv server`](../deploy/index.md). It is Alpha and not on PyPI yet:

```sh
pip install './integrations/prefect-krishiv[pyspark]'   # leave out [pyspark] for SQL only
prefect block register --module prefect_krishiv
```

SQL goes over [Arrow Flight SQL](flight-sql.md), so the server needs the `flight-sql` feature.

## Save the blocks once

<!-- no-run: needs prefect and prefect-krishiv -->
```python
from prefect_krishiv import KrishivConnector, KrishivCredentials

credentials = KrishivCredentials(host="krishiv.example", tls=True, token="...")
KrishivConnector(credentials=credentials, database="sales").save("sales")
```

Prefect stores the token as a secret value.

## Flows

<!-- no-run: needs prefect and prefect-krishiv -->
```python
from prefect import flow
from prefect_krishiv import KrishivConnector


@flow
def daily_orders() -> int:
    krishiv = KrishivConnector.load("sales")
    krishiv.query("INSERT OVERWRITE daily SELECT day, sum(amount) FROM orders GROUP BY day")
    return krishiv.query("SELECT count(*) AS n FROM daily").to_pylist()[0]["n"]
```

`query` returns an Arrow table. In an async flow, the methods of Prefect's database interface are also there:
`fetch_one`, `fetch_many`, `fetch_all`, `execute` and `execute_many`.

For DataFrame code, use the task, or `spark_session()` inside a task of your own:

<!-- no-run: needs prefect and prefect-krishiv -->
```python
from prefect import flow
from prefect_krishiv import KrishivConnector, krishiv_spark_task


def by_region(spark, table):
    spark.table(table).groupBy("region").count().write.mode("overwrite").saveAsTable("by_region")


@flow
def regions():
    krishiv_spark_task(KrishivConnector.load("sales"), by_region, "orders")
```

## Settings

| Block and field | Meaning |
| --- | --- |
| `KrishivCredentials.host`, `port` | The server's Spark Connect address. Default `localhost:15002`. |
| `KrishivCredentials.token` | The server's token, if it has one. |
| `KrishivCredentials.tls` | `True` to use TLS. A token is refused without it, except to this machine; a Spark task then needs the host name `localhost`. |
| `KrishivCredentials.ca_certificate` | A PEM file for a private CA. SQL only: for PySpark, set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` to the file before the process opens its first gRPC channel; gRPC does not read the system's certificate store. |
| `KrishivConnector.database` | The database that unqualified names use. |

## Limits

- Parameters are positional (`?`, a list). The named parameters of Prefect's database interface are refused.
- The driver is synchronous; the async methods run it on a thread. Cancelling the await does not cancel the query.
- `query`, `fetch_all` and `execute` read the whole result into memory, and `fetch_many` returns rows from the start of
  the result each time: the block keeps no cursor between calls.
- Each call uses its own connection and commits by itself. There is no transaction across statements, so write
  statements that are safe to run again.
- There is no deployment or work-pool type for Krishiv.

CI saves and loads the blocks under Prefect's test harness and runs flows against a server built from the same commit,
with the Prefect version in the package's lock file (`integrations/prefect-krishiv/uv.lock`).

Prefect is a trademark of Prefect Technologies. Apache Spark and Spark are trademarks of the Apache Software Foundation.
Krishiv is not affiliated with or endorsed by either.

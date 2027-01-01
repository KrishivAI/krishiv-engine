# Use Dagster with Krishiv

`dagster-krishiv` ([`integrations/dagster-krishiv`](../../integrations/dagster-krishiv)) is a Dagster resource for a
[`krishiv server`](../deploy/index.md). It is Alpha and not on PyPI yet:

```sh
pip install './integrations/dagster-krishiv[pyspark]'   # leave out [pyspark] for SQL only
```

SQL goes over [Arrow Flight SQL](flight-sql.md), so the server needs the `flight-sql` feature.

## Assets

<!-- no-run: needs dagster and dagster-krishiv -->
```python
from dagster import Definitions, EnvVar, MaterializeResult, asset
from dagster_krishiv import KrishivResource


@asset
def daily_orders(krishiv: KrishivResource) -> None:
    krishiv.execute("INSERT OVERWRITE sales.daily SELECT day, sum(amount) FROM sales.orders GROUP BY day")


@asset(deps=[daily_orders])
def busiest_day(krishiv: KrishivResource) -> MaterializeResult:
    best = krishiv.execute("SELECT day, total FROM sales.daily ORDER BY total DESC LIMIT ?", [1])
    return MaterializeResult(metadata={"day": str(best.column("day")[0])})


defs = Definitions(
    assets=[daily_orders, busiest_day],
    resources={"krishiv": KrishivResource(host="krishiv.example", tls=True, token=EnvVar("KRISHIV_TOKEN"))},
)
```

For DataFrame code, use a session:

<!-- no-run: needs dagster and dagster-krishiv -->
```python
@asset
def by_region(krishiv: KrishivResource) -> None:
    with krishiv.spark_session() as spark:
        spark.table("sales.orders").groupBy("region").count().write.mode("overwrite").saveAsTable("sales.by_region")
```

## Settings

| Field | Meaning |
| --- | --- |
| `host`, `port` | The server's Spark Connect address. Default `localhost:15002`. |
| `token` | The server's token, if it has one. Give it with `EnvVar`. |
| `database` | The database that unqualified names use. |
| `tls` | `True` to use TLS. A token is refused without it, except to this machine; a Spark session then needs the host name `localhost`. |
| `ca_certificate` | A PEM file for a private CA. SQL only: for PySpark, set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` to the file before the process opens its first gRPC channel; gRPC does not read the system's certificate store. |

## Limits

- There is no IO manager: an asset creates and fills its table with its own SQL.
- There is no partition mapping and no automatic lineage; declare dependencies with `deps`.
- `execute` reads the whole result into memory. Write large results to a table on the server instead.
- Each `execute` uses its own connection and commits by itself. There is no transaction across statements, so write
  statements that are safe to run again.
- Stopping a run is not guaranteed to cancel the query on the server.

CI materializes assets against a server built from the same commit, with the Dagster version in the package's lock file
(`integrations/dagster-krishiv/run.sh`).

Dagster is a trademark of Dagster Labs. Apache Spark and Spark are trademarks of the Apache Software Foundation. Krishiv
is not affiliated with or endorsed by either.

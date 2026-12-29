---
description: "Run dbt models on krishiv server, with the dbt-krishiv adapter or with dbt-spark's session method, and the limits of each."
---

# Use dbt with Krishiv

A dbt project can run its models on `krishiv server` in two ways.

| | `dbt-krishiv` | dbt-spark's `session` method |
|---|---|---|
| Status | Alpha: not on a package index. Tested with dbt-spark's functional tests | Works with the released dbt-spark; its two faults below are not ours to fix |
| Connection | Arrow Flight SQL (ADBC) | Spark Connect |
| Needs where dbt runs | `dbt-krishiv`; no Java | `dbt-spark[session]` and `pyspark[connect]`; no Java |
| dbt | Core 1.12 | tried with Core 1.12 and dbt-spark 1.11 |
| Query timeout | yes | no |

Both use dbt-spark's macros and, as dbt-spark does, run with ANSI mode off: an invalid cast gives `NULL`. dbt Fusion has
no adapter for Krishiv.

## Prepare the server

The server keeps table definitions in memory, and its default warehouse directory is deleted when it stops. Choose the
directory, and allow it if the server has authentication:

```bash
krishiv server \
  --conf spark.sql.warehouse.dir=/srv/krishiv/warehouse \
  --conf krishiv.io.local.allowedRoots=/srv/krishiv/warehouse
```

After a restart the files are there and the tables are not. A model then fails with `LOCATION_ALREADY_EXISTS`: empty the
warehouse directory and run `dbt build` again. Keep the data that dbt does not rebuild, such as sources and snapshots,
somewhere else.

dbt creates schemas and tables: on a server with authentication, its user needs the `admin` role or the grants for that
(see [Access control](../deploy/access-control.md)).
Tables replaced in place, which Delta table models and snapshots need, are newer than release 0.3.1.

## The dbt-krishiv adapter

Install it from a checkout of the repository, in the environment dbt runs in:

```bash
pip install './integrations/dbt-krishiv[python]'   # without [python] if you have no Python models
```

```yaml
# profiles.yml
shop:
  target: dev
  outputs:
    dev:
      type: krishiv
      host: localhost
      port: 15002
      schema: shop
      threads: 4
```

| Key | Default | Meaning |
|---|---|---|
| `host`, `port` | `localhost`, `15002` | the server's Spark Connect and Flight SQL port |
| `schema` | required | where the models go; leave `database` out |
| `catalog` | the server's default | the catalog of `schema` and of every other name without one. It is made current in each session; a catalog the server does not have is refused. In a [declared catalog](#what-does-not-work-yet) dbt cannot build models yet |
| `token` | none | sent as a bearer token; write `"{{ env_var('KRISHIV_SERVER_TOKEN') }}"`, never the token itself |
| `tls` | `false` | with a token it must be `true`: the profile is refused otherwise, so that the token is never sent in the clear. Only `localhost` and loopback addresses (`127.0.0.0/8`, `::1`) need no TLS. The server's certificate must be one this machine trusts. On Linux, `SSL_CERT_FILE` names the roots to trust instead; a Python model reads `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` |
| `query_timeout` | none | seconds; a statement that takes longer is cancelled on the server |

`dbt debug` tests the connection.

### Python models

The model's code runs in dbt's own process, and its DataFrames run on the server over Spark Connect:

```python
def model(dbt, spark):
    dbt.config(materialized="table", partition_by="day")
    return dbt.ref("orders").groupBy("day").count()
```

- Return a Spark, pandas or pandas-on-Spark DataFrame. It is written as Delta if `file_format` is not set.
- Packages in `dbt.config(packages=[...])` are not installed: install them where dbt runs.
- `query_timeout`, or the model's own `timeout`, is for the whole model. It stops the model's statements, not plain Python
  code.

## dbt-spark's session method

dbt-spark opens a Spark Connect session if the profile names the server in `spark.remote`:

```yaml
# profiles.yml
shop:
  target: dev
  outputs:
    dev:
      type: spark
      method: session
      host: localhost          # dbt-spark asks for it; the address used is spark.remote
      schema: shop
      threads: 1
      server_side_parameters:
        spark.remote: "sc://localhost:15002"
```

With a token, use `sc://host:15002/;token=...`: PySpark then always connects with TLS.

This method puts values into the SQL text itself, with two faults that are the same on Apache Spark:

- **An empty cell of a seed becomes the text `None`**, not `NULL`. The run does not fail, so check your seeds.
- **A quote in a value is not escaped.** A seed cell with a `'` in it fails with `PARSE_SYNTAX_ERROR`, or changes the statement.

`dbt-krishiv` has neither. Use the session method for projects without seeds, or load the data another way.

Python models fail on their second run: dbt-spark overwrites their Delta table with `overwriteSchema`, which the server
refuses.

## What does not work yet

| In the project | What happens | Use instead |
|---|---|---|
| `catalog` naming a declared catalog, with `dbt run`, `seed` or `snapshot` | `create schema` and the other namespace and table commands are refused | leave `catalog` out; queries over a declared catalog's tables can name it |
| `file_format: iceberg` | every write is refused | `delta` or `parquet` |
| `on_schema_change: sync_all_columns` on a Delta model, when a column left the model | dbt-spark itself stops: a Delta table does not drop a column here (`DROP COLUMN` is refused) | `dbt run --full-refresh` after the change. `append_new_columns`, and `sync_all_columns` that only adds columns, work |
| a contract with a `not_null` constraint on a Delta model | `SET NOT NULL` on a nullable column is refused, as Delta Lake refuses it | a `not_null` test |
| a contract with a `check` constraint on a Delta model | `ADD CONSTRAINT` is refused | a dbt test |
| `incremental_strategy: insert_overwrite` without `partition_by`, where the model reads its own table (`{{ this }}`) | the overwrite is refused | add `partition_by`, or `file_format: delta` with `merge` |
| `dbt clone` | `SHALLOW CLONE` is refused | `dbt run` in the other schema |
| `grants` | not supported | [`GRANT` statements](../deploy/access-control.md) outside dbt |
| `incremental_strategy: merge`, and snapshots, on Parquet | refused by dbt-spark | `file_format: delta` |
| a seed whose rows are longer than about 1,000 bytes, with `dbt-krishiv` | refused: the statement is over 1 MB | raise `krishiv.flightSql.maxStatementBytes` on the server |

dbt and dbt Core are trademarks of dbt Labs, Inc. Apache Spark, Delta Lake and Apache Iceberg are trademarks of their
owners. Krishiv is not affiliated with or endorsed by any of them.

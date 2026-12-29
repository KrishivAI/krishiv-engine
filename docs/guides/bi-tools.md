---
description: "Browse and query Krishiv from DBeaver, Apache Superset and ADBC over Arrow Flight SQL: driver set-up, connection strings and what each tool can do."
---

# BI and SQL tools: DBeaver, Apache Superset and ADBC

`krishiv server` serves [Arrow Flight SQL](flight-sql.md) on its Spark Connect port, so any tool with a Flight SQL
driver can browse its catalog and run SQL. This page sets up DBeaver, through the Apache Arrow Flight SQL JDBC driver,
Apache Superset, through the `flightsql-dbapi` SQLAlchemy dialect, and programs that use the ADBC Flight SQL driver.
All three were run against a `krishiv server` built with the `flight-sql` feature; the harnesses are named under each.

Start the server with a token (see [Securing a single-node server](../deploy/single-node-server-security.md)); the examples use
`localhost:15002` and a token `<token>`.

## DBeaver

DBeaver connects through a generic JDBC driver entry that you create once.

1. Download the Arrow Flight SQL JDBC driver, `flight-sql-jdbc-driver-19.0.0.jar`
   (Maven Central, `org.apache.arrow:flight-sql-jdbc-driver:19.0.0`).
2. **Database > Driver Manager > New**:
   - Driver name: `Krishiv (Flight SQL)`
   - Class name: `org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver`
   - URL template: `jdbc:arrow-flight-sql://{host}:{port}`
   - Default port: `15002`
   - Libraries: add the jar from step 1.
3. **Database > New Database Connection**, pick the driver, set host and port, and on the **Driver properties** tab
   add `token` = `<token>` and `useEncryption` = `true` (`false` only for a local server without TLS; the token then
   travels in plaintext). Instead of `token`, user name and password work too: the user is the token's principal and
   the password is the token.
4. The driver's Arrow memory module reads `java.nio` internals. If the connection fails with
   `ExceptionInInitializerError` or a `java.nio` access error, add these lines after `-vmargs` in `dbeaver.ini`
   (the second only when DBeaver runs on Java 24 or later) and restart DBeaver:

   ```text
   --add-opens=java.base/java.nio=ALL-UNNAMED
   --sun-misc-unsafe-memory-access=allow
   ```

What works: the navigator shows catalog `spark_catalog` with its databases, their tables and views, and each table's
columns with the driver's JDBC type names (`INT` shows as `INTEGER`, `STRING` as `VARCHAR`); temporary views of the connection's session appear under the empty catalog. The
SQL editor runs any statement (queries, DML, DDL, `SET`), the data editor pages through a table, and an `INSERT`
into a file-format table reports the rows it wrote (into a Delta or Iceberg table it reports `0`; see
[Flight SQL, Not supported yet](flight-sql.md#not-supported-yet)). Names with `_` or `%` are matched exactly: the server reports `\` as its search-string
escape, which DBeaver puts before those characters.

Not available: primary and foreign keys and indexes (Spark tables have none, so the tabs are empty), procedures and
functions in the navigator, and transactions (each statement commits on its own; leave DBeaver in auto-commit mode).

Harness: `jdbc_flight_sql_dbeaver_navigator` in `crates/krishiv-cli/tests/flight_sql.rs` replays the metadata calls
DBeaver's generic JDBC support makes when it connects and expands a table, then reads the data editor's first page.

## Apache Superset

Superset reaches a database through a SQLAlchemy dialect. `flightsql-dbapi` (Apache-2.0) provides one over Flight
SQL.

1. Install it into the Python environment Superset runs in:

   ```text
   pip install flightsql-dbapi==0.2.2
   ```

   With Superset's Docker Compose set-up, add the line `flightsql-dbapi==0.2.2` to `docker/requirements-local.txt`
   and rebuild.
2. **Settings > Database Connections > + Database**, choose **Other**, and enter the SQLAlchemy URI:

   ```text
   datafusion://localhost:15002?token=<token>
   ```

   `datafusion` is the name the package registers its dialect under; it speaks plain Flight SQL. Add `&insecure=true`
   for a server without TLS. Against TLS with a private CA, the CA must be in the trust store of the Superset host.
3. **Test Connection**, then **Connect**.

What works: the connection test; the dataset picker's databases (as schemas), tables and columns; SQL Lab, with
Superset's row limit added to each query; datasets and charts: Superset generates each chart's query (a grouped `COUNT(*)` and
`SUM` in the harness) and the server runs it as written.

Not available: catalogs other than `spark_catalog` in the dataset picker (the dialect does not list catalogs), and
prepared statements (the dialect inlines parameter values).

Harness: `superset_flight_sql_dataset_and_chart` in `crates/krishiv-cli/tests/flight_sql.rs` runs
`tests/scripts/flight_sql_superset.py`, which drives Superset 6.1.0's own code in process: the connection test, the
dataset picker's listings, a SQL Lab query and a chart query.

## ADBC

[ADBC](https://arrow.apache.org/adbc/) returns results as Arrow data, with no row conversion on the way. The Python
packages of the Flight SQL driver:

```text
pip install adbc-driver-flightsql==1.13.0 adbc-driver-manager==1.13.0 pyarrow
```

<!-- no-run: needs adbc-driver-flightsql and a running Flight SQL server -->
```python
from adbc_driver_flightsql import dbapi

options = {
    "adbc.flight.sql.authorization_header": "Bearer <token>",
    "adbc.flight.sql.rpc.with_cookie_middleware": "true",
}
with dbapi.connect("grpc+tls://localhost:15002", db_kwargs=options, autocommit=True) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM range(3)")
        print(cur.fetch_arrow_table())
```

Use `grpc://` for a server without TLS; the token then travels in plaintext. The cookie option keeps the statements of
one connection in one session, so a temporary view or a `SET` lasts until the connection closes. Keep `autocommit=True`:
there are no transactions.

What works: queries, DML and DDL; `execute_update` reports the rows an `INSERT` wrote into a file-format table;
`adbc_get_objects`, `adbc_get_table_schema` and `adbc_get_table_types`; `adbc_ingest` into temporary and permanent
tables in the `create`, `append`, `create_append` and `replace` modes. Temporary views of the connection's session are
listed under the empty catalog and schema.

Result types are Arrow types. A `TIMESTAMP` carries the session time zone, a `TIMESTAMP_NTZ` carries none, and a
year-month interval is an Arrow month interval.

Harness: `adbc_flight_sql_tpch_q1` and `adbc_flight_sql_tpch_q1_tls` in `crates/krishiv-cli/tests/flight_sql.rs` run
`tests/scripts/flight_sql_adbc.py`.

## Trademarks

DBeaver is a trademark of DBeaver Corporation. Apache, Apache Arrow and Apache Superset are trademarks of the Apache
Software Foundation. Krishiv is not affiliated with or endorsed by DBeaver Corporation or the ASF.

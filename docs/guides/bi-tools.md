---
description: "Browse and query Krishiv from DBeaver, Apache Superset, ADBC, Tableau and Power BI over Arrow Flight SQL: driver set-up, connection strings and which set-ups were tested."
---

# BI and SQL tools: DBeaver, Apache Superset, ADBC, Tableau and Power BI

`krishiv server` serves [Arrow Flight SQL](flight-sql.md) on its Spark Connect port, so any tool with a Flight SQL
driver can browse its catalog and run SQL. This page sets up DBeaver, through the Apache Arrow Flight SQL JDBC driver,
Apache Superset, through the `flightsql-dbapi` SQLAlchemy dialect, and programs that use the ADBC Flight SQL driver.
DBeaver, Superset and ADBC were run against a `krishiv server` built with the `flight-sql` feature; the harnesses are
named under each. [Tableau](#tableau) and [Power BI](#power-bi-and-odbc) have **not** been run against Krishiv.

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

## Tableau

**Not tested with Tableau.** The steps follow Tableau's and the driver's documentation.

Tableau reaches Krishiv through the same Arrow Flight SQL JDBC driver as DBeaver. Download
`flight-sql-jdbc-driver-19.0.0.jar` (Maven Central, `org.apache.arrow:flight-sql-jdbc-driver:19.0.0`), put it in
Tableau's driver folder and restart Tableau:

| System | Folder |
| --- | --- |
| Windows | `C:\Program Files\Tableau\Drivers` |
| macOS | `~/Library/Tableau/Drivers` |
| Linux (Tableau Server) | `/opt/tableau/tableau_driver/jdbc` |

The driver needs `--add-opens=java.base/java.nio=ALL-UNNAMED` on current Java versions (see the DBeaver step above).
If the connection fails with a `java.nio` access error, set it in the environment variable `JAVA_TOOL_OPTIONS` before
starting Tableau.

**Without a connector:** choose **Other Databases (JDBC)**, enter the URL
`jdbc:arrow-flight-sql://localhost:15002?useEncryption=true`, dialect **SQL-92**, the token's principal as user and the
token as password. Tableau then writes generic SQL, which may not all run on Krishiv.

**With the Krishiv connector:**
[`integrations/tableau-krishiv`](https://github.com/KrishivAI/krishiv-engine/tree/main/integrations/tableau-krishiv)
holds a connector that gives Tableau a connection dialog and a Spark SQL dialect. It is a plain
folder, not a packaged and signed `.taco` file, so Tableau loads it only from a directory you name at the start. Leave
Tableau's signature check on. Copy the folder into a directory of its own and start Tableau with:

```text
tableau -DConnectPluginsPath=<directory holding tableau-krishiv>
```

Then choose **Krishiv** in the connector list. **Require SSL** is checked by default; uncheck it only for a local server without TLS.

One known limit: a filter on a text value that holds a line feed, a carriage return or a form feed can match the wrong
rows. Tableau writes these characters as `\x0A`, `\x0D` and `\f`, which Spark SQL, and so Krishiv, reads as the plain
text `x0A`, `x0D` and `f`. Tableau's connector dialect has no literal style that avoids this and still escapes
backslashes.

## Power BI and ODBC

**Not tested with Power BI or any ODBC driver.**

ODBC tools can reach Krishiv through an Arrow Flight SQL ODBC driver, for example the Apache Arrow Flight SQL ODBC
driver that [Dremio distributes](https://www.dremio.com/drivers/odbc/) for Windows, macOS and Linux. Dremio documents
it for its own server. Create a data source (DSN) with:

| Key | Value |
| --- | --- |
| `Host` | `localhost` |
| `Port` | `15002` |
| `useEncryption` | `true` (`false` only for a local server without TLS) |

Do not put the token in the data source: a file DSN is stored in plain text, so anyone who can read it (for example in
`odbc.ini`) can use the token.

In Power BI Desktop choose **Get Data > ODBC**, pick the DSN and, at the credential prompt, choose **Database**: the user
name is the token's principal and the password is the token. This imports data; DirectQuery over ODBC needs a custom
connector, and Krishiv does not ship one.

## Trademarks

DBeaver is a trademark of DBeaver Corporation. Apache, Apache Arrow and Apache Superset are trademarks of the Apache
Software Foundation. Tableau is a trademark of Salesforce, Inc. Power BI and Windows are trademarks of the Microsoft
group of companies. Dremio is a trademark of Dremio Corporation. Krishiv is not affiliated with or endorsed by any of
these companies or the ASF.

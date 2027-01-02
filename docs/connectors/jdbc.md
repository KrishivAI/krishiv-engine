---
description: "Write a DataFrame to a PostgreSQL, MySQL or SQL Server table with Spark's JDBC writer options: what each option does, the column types, the transactions and the differences from Spark."
---

# JDBC (PostgreSQL, MySQL, SQL Server)

**Source: PostgreSQL, experimental (`krishiv.experimental.jdbc`). Sink: yes, batch, for PostgreSQL, MySQL and SQL Server.** `df.write().format("jdbc")` writes a DataFrame to a table
of one of these servers with the options of Spark's JDBC writer. There is no JVM and no driver to install.

The released CLI and Docker image have PostgreSQL. MySQL and SQL Server need a source build of the `krishiv` crate with the
`jdbc` feature; without it their URLs are refused with `KRISHIV_UNSUPPORTED_FEATURE`. The Python package refuses
`format("jdbc")`, `read.jdbc` and `write.jdbc` with `KRISHIV_UNSUPPORTED_FEATURE`; use a
[Python data source](python-data-sources.md) there.

## Write a table

```rust
df.write()
    .format("jdbc")
    .option("url", "jdbc:postgresql://db.example.com:5432/shop?sslmode=require")
    .option("dbtable", "public.orders")
    .option("user", "loader")
    .option("password", &password)
    .mode("append")
    .save("")
    .await?;
```

`df.write().jdbc(url, table, properties)` is the short form.

| Mode | The table exists | It does not exist |
|---|---|---|
| `errorifexists` (default) | fails, nothing is written | created |
| `ignore` | left as it is | created |
| `append` | rows are added | created |
| `overwrite` | dropped and created again; with `truncate=true` emptied and kept | created |

## Options

| Option | Default | Meaning |
|---|---|---|
| `url` | required | `jdbc:postgresql://host:port/database` or `jdbc:mysql://host:port/database`, with connection properties after `?`, or `jdbc:sqlserver://host:port;databaseName=database`, with properties after `;` |
| `dbtable` | required | the table to write; `query` is refused for a write |
| `user`, `password` | none | the sign-in |
| `truncate` | `false` | `overwrite` empties the table with `TRUNCATE TABLE` (`TRUNCATE TABLE ONLY` on PostgreSQL) instead of dropping it, so its columns, indexes and grants stay |
| `cascadeTruncate` | `false` | PostgreSQL: adds `CASCADE` to that `TRUNCATE` |
| `batchsize` | `1000` | rows sent in one batch |
| `isolationLevel` | `READ_UNCOMMITTED` | `NONE` (no transaction), `READ_UNCOMMITTED`, `READ_COMMITTED`, `REPEATABLE_READ` or `SERIALIZABLE` |
| `numPartitions` | none | `1` writes all rows over one connection, in one transaction; see [Transactions](#transactions) for higher numbers |
| `queryTimeout` | `0` (none) | seconds a statement may take; on MySQL and SQL Server, Krishiv closes the connection when they are over |
| `createTableOptions` | none | text added to the end of `CREATE TABLE` |
| `createTableColumnTypes` | none | column types for `CREATE TABLE`, such as `name CHAR(64), note VARCHAR(1024)` |
| `tableComment` | none | a comment for the created table; if the server refuses it, the write goes on and a warning is logged |
| `sessionInitStatement` | none | a statement run on each connection after it opens |

Any other option is a connection property, as in Spark.

### PostgreSQL connections

`sslmode` takes `disable`, `allow`, `prefer`, `require`, `verify-ca` and `verify-full`; the default is `prefer`, or `verify-full` with `ssl=true`. **`prefer` goes on
without encryption when the server has no TLS and also when the TLS handshake fails: use `verify-full` for a server on another network.**
When that happens with a server on another machine, the engine writes a warning to its log. The log is off by default: the CLI and the server show it with `KRISHIV_LOG=json`. `verify-ca` and `verify-full` check the certificate against the roots the machine
trusts (or `SSL_CERT_FILE`). `sslrootcert` is refused with `verify-ca` and
`verify-full`, because it would make the engine read a file of the machine it runs on; the other modes check no certificate and
ignore it.

### MySQL connections

The property names are those of Connector/J. `sslMode` takes `DISABLED`, `PREFERRED` (the default), `REQUIRED`, `VERIFY_CA` and
`VERIFY_IDENTITY`. `PREFERRED` and `REQUIRED` encrypt but do not check the certificate: use `VERIFY_IDENTITY` for a server on another
network. Without TLS (`DISABLED`) a password is refused unless `allowPublicKeyRetrieval=true` is set. `connectTimeout`,
`socketTimeout` and `jdbcCompliantTruncation` are followed. A URL with several hosts is refused.
Without `sslMode`, the older `useSSL`, `requireSSL` and `verifyServerCertificate` are read as Connector/J does, except that
`useSSL=false` together with one of the other two is refused.

### SQL Server connections

The property names are those of Microsoft's JDBC driver. `encrypt` is `true` by default, with a check of the certificate and the host
name; `trustServerCertificate=true` turns that check off, and `encrypt=false` encrypts only the sign-in. `encrypt=strict`, Windows and
Entra sign-in, and an instance name without a port are refused. `hostNameInCertificate`, `loginTimeout`, `socketTimeout`,
`applicationName` and `applicationIntent` are followed. The certificate is checked against the certificate store of the machine; a
small container image may have none.

## Column types

A table that the write creates has these types:

| Spark type | PostgreSQL | MySQL | SQL Server |
|---|---|---|---|
| `BOOLEAN` | `BOOLEAN` | `BIT(1)` | `BIT` |
| `TINYINT`, `SMALLINT` | `SMALLINT` | `TINYINT`, `SMALLINT` | `SMALLINT` |
| `INT`, `BIGINT` | `INTEGER`, `BIGINT` | `INTEGER`, `BIGINT` | `INTEGER`, `BIGINT` |
| `FLOAT`, `DOUBLE` | `FLOAT4`, `FLOAT8` | `FLOAT`, `DOUBLE PRECISION` | `REAL`, `DOUBLE PRECISION` |
| `DECIMAL(p, s)` | `NUMERIC(p, s)` | `DECIMAL(p, s)` | `DECIMAL(p, s)` |
| `STRING` | `TEXT` | `LONGTEXT` | `NVARCHAR(MAX)` |
| `CHAR(n)`, `VARCHAR(n)` | `CHAR(n)`, `VARCHAR(n)` | `CHAR(n)`, `VARCHAR(n)` | `CHAR(n)`, `VARCHAR(n)` |
| `BINARY` | `BYTEA` | `BLOB` | `VARBINARY(MAX)` |
| `DATE` | `DATE` | `DATE` | `DATE` |
| `TIMESTAMP`, `TIMESTAMP_NTZ` | `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP` | `TIMESTAMP`, `DATETIME` | `DATETIME` |
| `TIME(p)`; `TIMESTAMP_NTZ(p)` and `TIMESTAMP_LTZ(p)` with `p` above 6 | `TIME(p)`; `TIMESTAMP(p)`. Only with the Spark 4.3 profile. Values are rounded to six fraction digits. A `TIMESTAMP_LTZ(p)` is written as the wall time of the session time zone, but inside an array as the wall time of UTC, as Spark does | only with the Spark 4.3 profile | only with the Spark 4.3 profile |
| `ARRAY<T>` | `T[]` | none | none |

Any other type, such as a struct or a map, fails before the server is contacted.

MySQL's `TIMESTAMP` and `DATETIME` keep whole seconds and SQL Server's `DATETIME` keeps steps of about 3 milliseconds, as with
Spark. To keep microseconds, name the type in `createTableColumnTypes` or create the table first.

A `TIMESTAMP_NTZ` value reaches MySQL and SQL Server shifted by the session time zone's offset, as with Spark: in a session with
zone `Asia/Kolkata`, `2024-02-29 12:34:56` is stored as `2024-02-29 18:04:56`. PostgreSQL stores the value as it is.

## Transactions

Each partition is written over its own connection in one transaction (with `isolationLevel=NONE`, in none). The transactions are
committed one after another when all rows have been sent. They are not one transaction together:

- If a commit fails, the partitions committed before it stay in the table.
- A write that is run again after such a failure can add the same rows twice.
- If the connection breaks while a commit is on its way, nobody can tell whether the server took it. The write fails with
  `KRISHIV_WRITE_COMMIT_STATE_UNKNOWN` (SQLSTATE `40003`) and is never retried by the engine. Look at the table before you run it again.
- `overwrite` drops or empties the table before the rows are sent. If a later step fails, the old rows are gone.

`numPartitions=1` makes the rows of one write one transaction: all of them arrive, or none (not with
`isolationLevel=NONE`). To replace a table safely, write to a new
table and rename it on the server.

Cancelling a write rolls back the transactions that are not committed. A cancel does not interrupt a `DROP`, `TRUNCATE` or
`CREATE TABLE` that waits for a lock on the server; `queryTimeout` bounds that wait.

Behind PgBouncer in transaction mode, set its `max_prepared_statements` above zero: the writer uses named prepared
statements, and without the setting a write fails with SQLSTATE `26000` or `42P05`.
Make its pool at least as large as the number of partitions written at once, since each holds a server connection
until its transaction ends.

## Access and network rules

A session with an access policy needs `Modify` and `Create` on the server and database, in every mode. The runtime's egress rules are
checked against each address the host name resolves to. Both are checked before the server is contacted. Error messages do not contain
the password or the parameters of the URL.

## Differences from Spark

- PostgreSQL, MySQL and SQL Server URLs are accepted; other databases, Oracle among them, are refused with `KRISHIV_UNSUPPORTED_FEATURE`.
- `numPartitions` above `1` does not limit the connections: a write opens at most one per thread of the engine that has rows. Spark
  coalesces the rows to that number.
- An array of `TIMESTAMP_NTZ` is written. Spark fails on it with a `NullPointerException`.
- `numPartitions` below `1` is refused before the table is touched. Spark finds it after the table was emptied or created.
- PostgreSQL: `verify-ca` and `verify-full` check against the roots the machine trusts. Spark's driver reads `~/.postgresql/root.crt`.
- MySQL: `sslMode=PREFERRED` fails when the server has no TLS. Connector/J falls back to a connection without encryption.
- A connection property that changes what is written, trusted or signed in with, and that Krishiv does not follow, is refused by name.
- `partitionBy` is refused. Spark ignores it.
- A write with an idempotency key (`krishiv.write.idempotencyKey`, as an option or in the session; Spark has none) is refused:
  several transactions cannot promise that a second run writes nothing.
- Column types are checked before `overwrite` drops the table.
- `USING jdbc` tables and `saveAsTable` with `format("jdbc")` fail with `DATA_SOURCE_NOT_FOUND`.

---
description: "What Krishiv reads and writes in Iceberg and Delta tables, how to declare an Iceberg REST catalog, and idempotent writes."
---

# Iceberg and Delta tables, and catalogs

Krishiv reads Apache Iceberg tables and reads and writes Delta Lake tables without a JVM. This page covers what each format
supports in 0.3, how to declare an external catalog, and how to make a retried write safe.

## Delta tables

A Delta table is addressed by path or by a catalog name:

<!-- no-run: needs object-store credentials for s3://bucket -->
```sql
CREATE TABLE trips (id BIGINT, region STRING, amount DOUBLE) USING delta LOCATION 's3://bucket/trips';
INSERT INTO trips VALUES (1, 'east', 10.0);
SELECT region, sum(amount) FROM delta.`s3://bucket/trips` GROUP BY region;
```

| Operation | Support |
|---|---|
| Read, including partitioned tables | yes |
| `INSERT`, CTAS, `df.write.format("delta").save`, `saveAsTable`, `insertInto`, `writeTo` | yes |
| `DELETE`, `UPDATE` and `MERGE INTO` | yes, copy-on-write (a changed file is rewritten); see [Delta DML](delta-dml.md) |
| Deletion vectors on write | not written; rows are rewritten |
| Change data feed read | yes: `option("readChangeFeed", "true")` with a start (and an end) as a version or a timestamp, `table_changes` and `table_changes_by_path` in SQL; the rows carry `_change_type`, `_commit_version` and `_commit_timestamp`. Refusals: [Known differences](../concepts/known-differences.md#delta-change-data-feed-reads) |

Delta support is the `delta` cargo feature. Of the release artifacts, the Docker image, the Python wheel and the release `krishiv` binary are built
with it (see [What each artifact
includes](../get-started/install.md#what-each-artifact-includes)). A build without it refuses a Delta table with
`DATA_SOURCE_NOT_FOUND`: write one small table to check yours.

A table that uses a protocol feature Krishiv cannot read is refused with Spark's own error
(`DELTA_UNSUPPORTED_FEATURES_FOR_READ`) instead of being read wrongly. Writers commit with optimistic concurrency and
retry after losing a race; `krishiv.write.commitRetryTimeout` bounds all the attempts of one commit.

A Delta write is single-writer in 0.3: the rows of one statement are gathered to one task, which writes every data
file and makes the commit. The scans and the rest of the query before the write still run in parallel. Writing a
table's files from several workers, with one commit made by the coordinator, comes with distributed mode.

### Reading an older version of a Delta table

Time travel is not supported in 0.3. A Delta read option that would choose another version (`versionAsOf`,
`timestampAsOf`) is refused with `KRISHIV_UNSUPPORTED_FEATURE`, and a read option that would choose another snapshot of a
declared Iceberg table is refused with `UNSUPPORTED_FEATURE.TIME_TRAVEL`; neither is ignored, so you never get the
latest rows in place of the old ones. A read without such an option returns the latest version. To keep a version,
write it out (`df.write.format("delta").save(...)` or Parquet) before the next commit, or read the old version with
Spark.

### A schema on a Delta read

The columns of a Delta table come from its log. `spark.read.schema(..).format("delta").load(path)` is refused with
`KRISHIV_UNSUPPORTED_FEATURE`, although for Parquet, CSV and JSON a schema you give sets the columns. Drop `.schema(..)`;
see [the known difference](../concepts/known-differences.md#a-declared-schema-on-a-delta-read).

## Iceberg tables

An Iceberg table is read through a [declared catalog](#declare-a-catalog) (`SELECT * FROM lake.sales.orders`).
Iceberg is in the Docker image and, from 0.3.1, in the Python wheel (the 0.3.0 wheel does not have it; the release binary does). A table in a
local directory or on an object store can also be opened [by its path](#open-an-iceberg-table-by-its-path), with no catalog. To try a catalog,
point a declared one at an Iceberg REST catalog you run, or at [a SQLite catalog file PyIceberg
wrote](#share-a-sqlite-catalog-with-pyiceberg). Reads cover position deletes, deletion vectors and equality deletes.

Writing Iceberg tables needs a declared catalog with `krishiv.catalog.<name>.option.write = true`; without it every
table of the catalog is read-only: `INSERT`, `DELETE`, `UPDATE` and `MERGE` are refused with Spark's
`UNSUPPORTED_FEATURE.TABLE_OPERATION` (for an insert, a WARN line in the server log names the option). With it,
`INSERT INTO`, `INSERT OVERWRITE` (the whole table), `DataFrame.writeTo(...).append()`, `insertInto` and append-mode
`saveAsTable` write through the catalog, and `DELETE` and `UPDATE` rewrite the data files they touch (copy-on-write).
A `DELETE` whose condition selects whole data files (by partition or by column statistics) removes them without
rewriting anything, as Spark does. `USE lake.ns` makes `ns` the current namespace, so bare names resolve there. Not
yet available: `INSERT ... PARTITION`, a dynamic partition overwrite, `REPLACE WHERE`, a multi-table insert, `CREATE
TABLE ... USING iceberg`, a writer's create, replace or overwrite, and `MERGE INTO` an Iceberg table (refused with
`KRISHIV_UNSUPPORTED_FEATURE`). Use Spark for those, or write the table as Delta or Parquet.

## Declare a catalog

A catalog is declared by settings. In server mode they are startup settings; an embedded session sets them on its
builder. The same keys under Spark's `spark.sql.catalog.<name>` prefix are accepted.

```text
krishiv.catalog.lake.type          = iceberg-rest
krishiv.catalog.lake.uri           = https://catalog.example.com/api/catalog
krishiv.catalog.lake.warehouse     = analytics
krishiv.catalog.lake.storage       = allowed-prefixes
krishiv.catalog.lake.auth          = client-credentials
krishiv.catalog.lake.clientId      = krishiv
krishiv.catalog.lake.clientSecret  = env:LAKE_SECRET
krishiv.catalog.lake.tokenEndpoint = https://idp.example.com/oauth2/token
krishiv.catalog.default            = lake
```

The catalog types Krishiv serves are `iceberg-rest`, `sql` ([an Iceberg SQL catalog on a SQLite
file](#share-a-sqlite-catalog-with-pyiceberg)) and `hadoop` ([a warehouse directory as Spark's Hadoop catalog lays it
out](#read-a-spark-hadoop-catalog-warehouse)), in every wheel, release binary and container image (a binary built
with the `catalog-iceberg-rest` feature has all three). The other values (`hive`, `unity`, `glue`, `memory`) are recognised
in a declaration but a server refuses to start with one. Catalog storage is `vended` by default for `iceberg-rest`: the catalog hands out a short-lived credential for each table
and Krishiv uses only that credential's keys. Set `storage = allowed-prefixes` to use the session's own credentials
for the prefixes you list instead. A write (`INSERT`, `DELETE`, `UPDATE`, a writer's append) and a
maintenance procedure (`CALL lake.system.rewrite_data_files(...)`) ask the catalog for credentials that write for
the table they change, and only for that table: a statement the caller may not write fails before it reads or writes a file,
and the other tables it reads keep read credentials. A catalog that answers with remote signing instead of credentials is refused
with `KRISHIV_UNSUPPORTED_FEATURE`, and so is `storage = remote-signing`. The `sql` and `hadoop` catalogs have no vended credentials
(their files are local), so `storage = vended` on them is refused.

A vended answer's `s3.endpoint` is not used: against an S3-compatible store that is not AWS (MinIO, for example), set
`fs.s3a.endpoint` and `fs.s3a.path.style.access` on the session, or reads go to the AWS endpoint.

| Key | Meaning |
|---|---|
| `type`, `uri`, `warehouse` | the catalog kind, its endpoint and its warehouse |
| `auth` | `none` (default), `token`, `client-credentials` or `delegated` |
| `token`, `clientSecret` | a secret by reference: `env:NAME` or `file:/path`, never the value |
| `delegation` | with `auth = delegated`: `exchange` (RFC 8693 token exchange, default) or `forward` (the caller's own token); needs `audience` |
| `storage` | `vended` (default for `iceberg-rest`: the catalog hands out credentials per table) or `allowed-prefixes` (the session's credentials, for the prefixes you list) |
| `tenants` | the tenants that may use the catalog; absent means every tenant |
| `allowInsecure` | allows an `http://` uri, server mode only |

With `auth = delegated` every request to the catalog carries the calling user's identity, so the catalog decides what
that user may see. Declaring a catalog never connects: a catalog that is down does not stop the server. The names
`delegation` and `vended` are reserved for engine settings. `krishiv.catalog.requestTimeout`, `maxMetadataBytes` and
`maxColumns` bound one request, one piece of metadata and one schema.

### Share a SQLite catalog with PyIceberg

A catalog of type `sql` is Iceberg's JDBC catalog in one SQLite file, the file PyIceberg's `SqlCatalog` and Spark's
`JdbcCatalog` use. Krishiv, PyIceberg and Spark on one machine share their Iceberg tables through it, with no catalog
server:

```text
krishiv.catalog.lake.type = sqlite
krishiv.catalog.lake.uri  = sqlite:////data/lake/catalog.db
```

The `uri` is the one PyIceberg takes (`sqlite:///` and the path, so an absolute path has four slashes); Java's form
`jdbc:sqlite:/data/lake/catalog.db` is accepted too, and Spark's `spark.sql.catalog.lake.type = jdbc` declares the same
catalog. A PyIceberg catalog opened as `SqlCatalog("lake", uri="sqlite:////data/lake/catalog.db", warehouse=...)` sees
the same namespaces and tables:

<!-- no-run: the sqlite catalog is not in the 0.3.2 wheel; block 3 continues block 2 -->
```python
from krishiv.sql import SparkSession

spark = (
    SparkSession.builder.config("krishiv.catalog.lake.type", "sqlite")
    .config("krishiv.catalog.lake.uri", "sqlite:////data/lake/catalog.db")
    .create()
)
spark.sql("SELECT * FROM lake.db.events").show()
```

- **Rows of one catalog.** The file can hold several catalogs; Krishiv reads the rows whose `catalog_name` is the
  declared name. `option.catalogName` reads another one (the name PyIceberg or Spark gave theirs).
- **The file.** A file without the catalog tables gets them (`iceberg_tables` and `iceberg_namespace_properties`, as
  PyIceberg makes them); a file PyIceberg or Spark made is used as it is, its schema never changed. A server opens
  the file only at an absolute path under `krishiv.io.local.allowedRoots`.
- **Every query reads the file afresh**, so a table PyIceberg or Spark commits is seen by the next query.
- **Reads** cover every table of the file whose metadata file is on the local disk and uncompressed; a table whose
  metadata is on an object store, or is compressed with gzip (`write.metadata.compression-codec = gzip`, files named
  `*.gz.metadata.json`), is refused with `KRISHIV_UNSUPPORTED_FEATURE`. Writes through a `sql` catalog, and `VERSION AS OF`
  on its tables, are not available yet: write with PyIceberg or Spark.
- **Keep the file on a local disk.** Commits are compare-and-swap on the table's row, which relies on SQLite's file
  locking. Do not put the `.db` file on a network file system (NFS, SMB) or an object store path, where that locking
  does not hold and two writers can both believe they committed.

### Read a Spark Hadoop catalog warehouse

A catalog of type `hadoop` reads the tables Spark's Hadoop catalog (`spark.sql.catalog.<name>.type = hadoop`) keeps
in a warehouse directory, with no catalog server: one directory per namespace level, and per table a `metadata/`
directory with `v<N>.metadata.json` files and `version-hint.text`.

```text
krishiv.catalog.lake.type      = hadoop
krishiv.catalog.lake.warehouse = /data/lake/warehouse
```

Spark's own keys (`spark.sql.catalog.lake = org.apache.iceberg.spark.SparkCatalog`, `.type = hadoop`, `.warehouse`)
declare the same catalog. The warehouse is an absolute path, `file:/path` or `file:///path`; a server opens it only
under `krishiv.io.local.allowedRoots`, and every directory and file it opens there is checked as what it opened, so a
link cannot lead a read out of those folders.

- **Every query reads the warehouse afresh**, so a table Spark commits is seen by the next query. A table is at the
  version its `version-hint.text` names, or at a later `v<N>.metadata.json` when one exists (a writer that stopped
  before it moved the hint), or, with no readable hint, at the highest version in the directory, as Spark reads it.
- **Reads** cover uncompressed metadata files, as for a `sql` catalog; `VERSION AS OF` reads an older snapshot.
- **Writes need `krishiv.catalog.lake.option.write = true`**; without it the catalog is read-only. A commit makes the
  next `v<N>.metadata.json` in one step that fails when the file exists, so of two Krishiv writers on one table one
  commits first and the other applies its change on top. A table with `write.metadata.path` set or with compressed
  metadata files is refused before anything changes. Creating, altering and dropping tables stays with Spark.
- **Do not write one table from Spark and Krishiv at the same time.** On a local file system Spark's own commit is a
  rename, which can replace a version another writer has just made, and that writer's change is then lost.
- **Object stores.** A `hadoop` catalog whose warehouse is on an object store (`s3://`, `gs://`, `abfss://`) is
  refused at startup with `KRISHIV_UNSUPPORTED_FEATURE`: keep such tables in a `sql` or `iceberg-rest` catalog.

### Open an Iceberg table by its path

`spark.read.format("iceberg").load("/data/lake/orders")` reads the table in that directory, the one that holds
`metadata/`, with no catalog declared. An object store URL (`s3://bucket/lake/orders`) works the same way.

```python
orders = spark.read.format("iceberg").load("/data/lake/orders")
updates.write.format("iceberg").mode("append").save("/data/lake/orders")
```

- **The directory is a table of Spark's file-system layout** (`v<N>.metadata.json`, `version-hint.text`), as the tables
  of a [`hadoop` catalog](#read-a-spark-hadoop-catalog-warehouse) are. A server opens it only under
  `krishiv.io.local.allowedRoots`. On an object store the prefix takes the directory's place.
- **Every file must be inside the directory.** A metadata, manifest, data or delete file elsewhere is refused, also when
  a link leads there. A table that was copied or moved still names its old directory and is refused as well.
- **Saving is off by default.** Set `krishiv.iceberg.pathTables.writes = true` when the server or session starts; `SET`
  in a session does not change it. `append` and `overwrite` (also with `overwrite-mode=dynamic`) write to a table that
  exists. The writer does not create one, and it refuses `partitionBy`: the table's own partitioning applies.
- **Refused before anything is written**: a table that puts data or metadata outside its directory
  (`write.data.path`, `write.metadata.path`), keeps compressed metadata files, or sets
  `write.metadata.delete-after-commit.enabled = true`.
- **Saving to an object store needs conditional puts** (`If-None-Match: *`), so that of two writers only one creates the
  next version. Before its first commit to a store, a server creates a small object `_krishiv-probe-...` twice under the
  table's `metadata/` and deletes it. When the store accepts the second create, or refuses the condition, the save fails
  and the table is unchanged. The writer needs permission to create and delete objects there.
- **Do not write one table from Spark and Krishiv at the same time**, for the reason given for a `hadoop` catalog.
- A metadata table by path (`load("/data/lake/orders#snapshots")`) is refused with `KRISHIV_UNSUPPORTED_FEATURE`.
- SQL on a path (`` SELECT * FROM iceberg.`/data/lake/orders` ``), and `UPDATE`, `DELETE`, `MERGE` and procedures on
  one, are not available: declare a catalog for those.

## Maintenance procedures (`CALL`)

A declared Iceberg REST catalog runs Iceberg's table maintenance procedures with Spark's syntax, in the catalog's
`system` namespace. Arguments are named (`table => 'db.t'`) or positional, and `table` is required. A `CALL` needs
`option.write = true` on the catalog, like any change to a table; without it the call is refused as read-only. It runs
with `storage = allowed-prefixes`, as in the [declaration above](#declare-a-catalog), and with vended credentials (the
default for `iceberg-rest`): the engine then asks the catalog for credentials that write, before it reads a file. A
table that asks for remote signing is refused (`KRISHIV_UNSUPPORTED_FEATURE`).

<!-- no-run: needs a configured Iceberg REST catalog named lake -->
```sql
CALL lake.system.expire_snapshots(table => 'sales.orders', older_than => TIMESTAMP '2026-11-01 00:00:00', retain_last => 5);
CALL lake.system.rewrite_data_files(table => 'sales.orders');
CALL lake.system.rewrite_manifests('sales.orders');
CALL lake.system.remove_orphan_files(table => 'sales.orders', dry_run => true);
```

| Procedure | Arguments | Not yet available (refused with `KRISHIV_UNSUPPORTED_FEATURE`) |
|---|---|---|
| `expire_snapshots` | `older_than`, `retain_last`, `max_concurrent_deletes`, `stream_results`, `snapshot_ids`, `clean_expired_metadata` | none |
| `rewrite_data_files` | `strategy`, `sort_order`, `options`, `where`, `branch` | `branch`, and `zorder(...)` or `hilbert(...)` in `sort_order` |
| `rewrite_manifests` | `use_caching`, `spec_id`, `sort_by` | none |
| `remove_orphan_files` | `older_than`, `location`, `dry_run`, `max_concurrent_deletes`, `file_list_view`, `equal_schemes`, `equal_authorities`, `prefix_mismatch_mode`, `prefix_listing`, `stream_results` | `file_list_view`, `prefix_listing => true` |

Spark's other procedures (`rollback_to_snapshot`, `add_files`, `register_table` and the rest) are not offered: a `CALL`
to one fails with Spark's `FAILED_TO_LOAD_ROUTINE`, and a catalog that is not declared with `MISSING_CATALOG_ABILITY.PROCEDURES`. A bad argument fails with `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT`, a table that does
not exist with `KRISHIV_ICEBERG_PROCEDURE_TABLE_NOT_FOUND`, and `expire_snapshots` and `remove_orphan_files` on a table whose `gc.enabled` property is false with
`KRISHIV_ICEBERG_PROCEDURE_GC_DISABLED`; see the [error classes](../reference/errors/krishiv.md).

## Make a retried write safe

A job that retries a statement after a timeout can append the same rows twice. Give the logical write a key and the
retry writes nothing:

<!-- no-run: the sqlite catalog is not in the 0.3.2 wheel; block 3 continues block 2 -->
```python
spark.conf.set("krishiv.write.idempotencyKey", "orders-2026-11-23")
df.write.format("delta").mode("append").save("s3://bucket/orders")
spark.conf.unset("krishiv.write.idempotencyKey")
```

A write whose key is already recorded in the target table's commits succeeds and writes nothing. The key is scoped to
the table, lasts as long as the commit that holds it, and is set per logical write: while it stays set, every later
write to the same table with the same key writes nothing. `UPDATE`, `DELETE` and `MERGE` refuse a key set on the
session.
